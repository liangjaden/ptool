#!/usr/bin/env python3
"""Conservative M-Team refill and pressure release worker.

The worker is deliberately subordinate to the global allocation shadow. It
cannot add or delete while account evidence is stale, and a physical delete
requires an explicit pressure plan plus a unique, existing qB content path.
"""

import argparse
from collections import Counter
import fcntl
import json
import os
from pathlib import Path
import re
import requests
import subprocess
import time
import urllib.parse


GIB = 1 << 30


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--max-bytes", type=int, default=64 * GIB)
    parser.add_argument("--retain-bytes", type=int, default=1 * (1 << 40))
    parser.add_argument("--audit-log", default="/var/log/ptool/mteam-release.jsonl")
    return parser.parse_args()


def audit(path, result):
    record = dict(result)
    record.setdefault("ts", int(time.time()))
    print(json.dumps(record, ensure_ascii=False))
    target = Path(path)
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with target.open("a") as stream:
        print(json.dumps(record, ensure_ascii=False), file=stream)


def hold(args, reason, **extra):
    audit(args.audit_log, {"event": "hold", "reason": reason, **extra})
    return None


def load_client(config_path):
    text = Path(config_path).read_text()
    block = re.search(r"(?ms)^\[\[clients\]\].*?(?=^\[\[|\Z)", text)
    if block is None:
        raise ValueError("local qB configuration is missing")

    def field(name):
        match = re.search(r"(?m)^" + re.escape(name) + r"\s*=\s*['\"]([^'\"]*)['\"]",
                          block.group(0))
        return match.group(1) if match else ""

    raw = field("url")
    parsed = urllib.parse.urlsplit(raw)
    if parsed.scheme not in {"http", "https"} or parsed.hostname not in {"localhost", "127.0.0.1", "::1"}:
        raise ValueError("local qB endpoint is not local")
    base = f"{parsed.scheme}://{parsed.hostname}:{parsed.port or (443 if parsed.scheme == 'https' else 80)}"
    return {"base": base, "username": field("username") or urllib.parse.unquote(parsed.username or ""),
            "password": field("password") or urllib.parse.unquote(parsed.password or "")}


def load_plan(args):
    reports = sorted(Path("/var/lib/ptool-allocation-shadow").glob("20*.json"))
    if not reports:
        return hold(args, "missing_allocation_shadow")
    try:
        data = json.loads(reports[-1].read_text())
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return hold(args, "invalid_allocation_shadow")
    observed = data.get("observed_at")
    if type(observed) is not int or not 0 <= time.time() - observed < 7200:
        return hold(args, "stale_allocation_shadow")
    allocation = data.get("allocation") or {}
    if "mteam" in allocation.get("paused_sites", []):
        return hold(args, "mteam_paused")
    policy = allocation.get("executor_policy", {}).get("mteam")
    if not isinstance(policy, dict) or policy.get("enabled") is not True:
        return hold(args, "mteam_executor_not_enabled")
    return data, data.get("global_allocation") or {}


def global_release_allowed(plan):
    if plan.get("release_allowed") is not True:
        return False
    return any(item.get("site") == "mteam" and
               item.get("kind") == "ordinary_brush" and
               int(item.get("releasable_tasks", 0)) > 0
               for item in plan.get("reclaim_order", []))


def run_worker(args):
    loaded = load_plan(args)
    if loaded is None:
        return 0
    plan_data, global_plan = loaded
    if args.max_bytes < 0 or args.retain_bytes < 0:
        raise ValueError("invalid release limits")
    client = load_client(args.config)
    lock_path = Path(args.config).with_name("client-local.lock")
    lock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with lock_path.open("a") as lock:
        deadline = time.monotonic() + 60
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    hold(args, "client_lock_unavailable")
                    return 0
                time.sleep(.2)
        session = requests.Session()
        session.trust_env = False
        base = client["base"]
        session.headers["Referer"] = base + "/"
        try:
            login = session.post(base + "/api/v2/auth/login",
                                 data={"username": client["username"],
                                       "password": client["password"]},
                                 timeout=(4, 15), allow_redirects=False)
            login.raise_for_status()
            if login.text.strip() != "Ok.":
                hold(args, "qbit_auth_failed")
                return 0

            def get(path, **params):
                response = session.get(base + "/api/v2/" + path, params=params,
                                       timeout=(4, 45), allow_redirects=False)
                response.raise_for_status()
                return response.json()

            def tags(torrent):
                return {str(item).strip() for item in str(torrent.get("tags", "")).split(",") if str(item).strip()}

            tasks = get("torrents/info", limit=-1)
            if not isinstance(tasks, list) or not tasks or any(type(t.get("amount_left")) is not int or t["amount_left"] < 0
                                                               for t in tasks):
                hold(args, "invalid_qbit_inventory")
                return 0
            reserve = max(50 * GIB, int(plan_data.get("reserve_bytes", 0)))
            free = get("sync/maindata", rid=0).get("server_state", {}).get("free_space_on_disk")
            if type(free) is not int or free < 0:
                hold(args, "unknown_qbit_free_space")
                return 0
            mteam = [t for t in tasks if t.get("category") == "_brush" and "site:mteam" in tags(t)]
            seeds = [t for t in mteam if t.get("state") in {"uploading", "stalledUP", "forcedUP"} and t.get("amount_left") == 0]
            pending = [t for t in mteam if t.get("amount_left", 0) > 0]
            net = free - sum(t["amount_left"] for t in tasks) - reserve
            floor = max(args.retain_bytes, 1024 * GIB)
            pool = sum(t.get("size", 0) for t in seeds)
            gap = floor - pool - sum(t.get("size", 0) for t in pending)
            flags = set(get("torrents/tags"))
            budget = max(0, min(args.max_bytes, pool - floor, -net))
            result = dict(event="completed", ts=int(time.time()), pool_bytes=pool,
                          retain_bytes=floor, release_budget=budget, net_bytes=net,
                          gap_bytes=gap, apply=args.apply, selected_count=0,
                          added=[], pending=len(pending))

            def ptool(*argv):
                return subprocess.run(["/home/workplace/ptool", "--config", args.config,
                                       "--timeout", "20", *argv], capture_output=True,
                                      check=True, timeout=55).stdout

            if gap > 0 and net > 128 * GIB and "_noadd" not in flags and len(pending) < 8:
                candidates = json.loads(ptool("search", "mteam", "", "--json"))["torrents"]
                known = {t.get("name") for t in tasks}
                existing = set().union(*(tags(t) for t in tasks))
                options = [t for t in candidates if re.fullmatch(r"mteam\.\d+", t.get("Id", ""))
                           and t.get("DownloadMultiplier") == 0
                           and not (t.get("Paid") or t.get("HasHnR") or t.get("PolicyUnknown") or t.get("IsCurrentActive"))
                           and t.get("Seeders", 0) >= 5 and 0 < t.get("Size", 0) <= 5 * GIB
                           and t.get("IsSizeAccurate") and t.get("DiscountEndTime", 0) > time.time() + 7200
                           and t.get("Name") not in known and "refill-" + t.get("Id", "") not in existing]
                result["candidates"] = len(options)
                for item in sorted(options, key=lambda value: -value["Size"]):
                    if gap <= 0 or len(result["added"]) >= 8 - len(pending):
                        break
                    if item["Size"] > net - 128 * GIB or item["Name"] in known:
                        continue
                    marker = "refill-" + item["Id"]
                    if args.apply:
                        try:
                            ptool("add", "local", item["Id"], "--add-category", "_brush",
                                  "--add-tags", "site:mteam,_private,nodel," + marker)
                        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                            result.setdefault("failed", []).append(item["Id"])
                            if len(result["failed"]) >= 3:
                                break
                            continue
                        time.sleep(1)
                        found = get("torrents/info", tag=marker)
                        if not any(marker in tags(t) and t.get("category") == "_brush" for t in found):
                            result["unverified"] = item["Id"]
                            break
                    known.add(item["Name"])
                    result["added"].append(item["Id"])
                    gap -= item["Size"]
                    net -= item["Size"]
            elif budget and "_nodel" not in flags:
                if not global_release_allowed(global_plan):
                    result["release_hold"] = "global_plan_does_not_authorize_release"
                else:
                    paths = Counter(t.get("content_path") for t in tasks if t.get("content_path"))
                    eligible = [t for t in seeds if 0 < t.get("size", 0) <= budget
                                and t.get("state") == "stalledUP"
                                and tags(t) <= {"_private", "site:mteam"}
                                and t.get("content_path") and paths[t["content_path"]] == 1
                                and 0 < t.get("completion_on", 0) < time.time() - 7 * 86400
                                and os.path.exists(t["content_path"])]
                    if eligible:
                        victim = min(eligible, key=lambda t: (t.get("ratio", 0), t.get("completion_on", 0)))
                        result.update(selected_count=1, selected_bytes=victim["size"], hashes=[victim["hash"]])
                        if args.apply:
                            deleted = session.post(base + "/api/v2/torrents/delete",
                                                   data={"hashes": victim["hash"], "deleteFiles": "true"},
                                                   timeout=(4, 30), allow_redirects=False)
                            deleted.raise_for_status()
                            result["verified_deleted"] = int(not get("torrents/info", hashes=victim["hash"]))
            audit(args.audit_log, result)
            return 0
        finally:
            try:
                session.post(base + "/api/v2/auth/logout", timeout=(3, 10), allow_redirects=False)
            except requests.RequestException:
                pass


def main():
    args = parse_args()
    try:
        return run_worker(args)
    except (OSError, ValueError, requests.RequestException, subprocess.SubprocessError, json.JSONDecodeError) as error:
        hold(args, "worker_error", error_type=type(error).__name__)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
