#!/usr/bin/env python3
"""Apply a bounded IYUU reclaim only when the local client is under pressure."""

import argparse
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import time
from urllib.parse import unquote, urlsplit


GIB = 1 << 30
DEFAULT_HEADROOM = 5 * GIB
DEFAULT_MAX_DEMAND = 8 * GIB
DEFAULT_CLIENT = "local"


def parse_size(value):
    if isinstance(value, bool):
        raise ValueError("invalid size")
    if isinstance(value, int):
        return value
    if not isinstance(value, str):
        raise ValueError("invalid size")
    match = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([KMGTPE]?)(?:iB|B)\s*", value, re.I)
    if not match:
        raise ValueError("invalid size")
    unit = " KMGTPE".index(match.group(2).upper())
    return int(float(match.group(1)) * (1024 ** unit))


def plan_reclaim(free_bytes, reserve_bytes, remaining_bytes,
                 headroom_bytes=DEFAULT_HEADROOM,
                 pending_cap_bytes=None,
                 max_demand_bytes=DEFAULT_MAX_DEMAND):
    values = (free_bytes, reserve_bytes, remaining_bytes, headroom_bytes,
              max_demand_bytes)
    if any(type(value) is not int or value < 0 for value in values):
        raise ValueError("invalid reclaim accounting")
    if pending_cap_bytes is not None and (
            type(pending_cap_bytes) is not int or pending_cap_bytes < 0):
        raise ValueError("invalid pending accounting cap")
    if max_demand_bytes == 0:
        return None
    # Every unfinished torrent is a real disk obligation.  A bounded reclaim
    # batch limits how much can be released in one pass, but it must not hide
    # the rest of the pending download from the next admission decision.
    protected_pending = (remaining_bytes if pending_cap_bytes is None else
                         min(remaining_bytes, pending_cap_bytes))
    target = reserve_bytes + headroom_bytes + protected_pending
    if free_bytes >= target:
        return None
    demand = min(max_demand_bytes, target - free_bytes)
    if demand <= 0:
        return None
    return {
        "free_bytes": free_bytes,
        "target_bytes": target,
        "reserve_bytes": reserve_bytes,
        "remaining_bytes": remaining_bytes,
        "protected_pending_bytes": protected_pending,
        "demand_bytes": demand,
    }


def load_local_client(config_path, client_name=DEFAULT_CLIENT):
    text = Path(config_path).read_text()
    blocks = re.findall(r"(?ms)^\[\[clients\]\].*?(?=^\[\[|\Z)", text)

    def field(block, name):
        match = re.search(r"(?m)^" + re.escape(name) +
                          r"\s*=\s*(['\"])(.*?)\1\s*(?:#.*)?$", block)
        return match.group(2) if match else ""

    clients = []
    for block in blocks:
        clients.append({"name": field(block, "name"), "type": field(block, "type"),
                        "url": field(block, "url"), "username": field(block, "username"),
                        "password": field(block, "password"),
                        "brushMinDiskSpace": field(block, "brushMinDiskSpace")})
    clients = [item for item in clients if item["name"] == client_name]
    if len(clients) != 1 or clients[0]["type"] != "qbittorrent":
        raise ValueError("local qBittorrent configuration is unavailable")
    client = clients[0]
    raw_url = client.get("url")
    parsed = urlsplit(raw_url or "")
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("invalid local qBittorrent URL")
    if parsed.hostname not in {"localhost", "127.0.0.1", "::1"}:
        raise ValueError("reclaim dispatcher accepts only local qBittorrent")
    username = client.get("username") or unquote(parsed.username or "")
    password = client.get("password") or unquote(parsed.password or "")
    reserve = parse_size(client.get("brushMinDiskSpace", 0))
    return dict(base=raw_url.rstrip("/") + "/api/v2/", username=username,
                password=password, reserve=reserve)


def read_inventory(config_path, client_name=DEFAULT_CLIENT):
    import requests

    client = load_local_client(config_path, client_name)
    with requests.Session() as session:
        session.trust_env = False
        session.headers["Referer"] = client["base"].split("api/v2/", 1)[0]
        login = session.post(client["base"] + "auth/login",
                             data={"username": client["username"],
                                   "password": client["password"]},
                             timeout=(4, 15), allow_redirects=False)
        login.raise_for_status()
        # qBittorrent 5.x no longer exposes free_space_on_disk from
        # transfer/info.  It remains in the server_state object returned by
        # sync/maindata.  Keep the older endpoint as a cheap first attempt and
        # fall back to the version-independent state endpoint.
        transfer = session.get(client["base"] + "transfer/info",
                               timeout=(4, 15), allow_redirects=False)
        transfer.raise_for_status()
        state = transfer.json()
        free = extract_free_space(state)
        if free is None:
            main = session.get(client["base"] + "sync/maindata",
                               params={"rid": 0}, timeout=(4, 60),
                               allow_redirects=False)
            main.raise_for_status()
            free = extract_free_space(main.json().get("server_state"))
        if type(free) is not int or free < 0:
            raise ValueError("qBittorrent free space is unknown")
        response = session.get(client["base"] + "torrents/info",
                               params={"filter": "all"},
                               timeout=(4, 30), allow_redirects=False)
        response.raise_for_status()
        torrents = response.json()
        if not isinstance(torrents, list):
            raise ValueError("qBittorrent inventory is invalid")
        remaining = 0
        errors = 0
        for torrent in torrents:
            left = torrent.get("amount_left")
            if type(left) is not int or left < 0:
                raise ValueError("qBittorrent remaining size is invalid")
            remaining += left
            if torrent.get("state") in {"error", "missingFiles", "unknown"}:
                errors += 1
        return dict(free_bytes=free, reserve_bytes=client["reserve"],
                    remaining_bytes=remaining, error_tasks=errors,
                    task_count=len(torrents))


def extract_free_space(payload):
    """Return qBittorrent's integer free-space field from either API shape."""
    if not isinstance(payload, dict):
        return None
    value = payload.get("free_space_on_disk")
    return value if type(value) is int and value >= 0 else None


def append_audit(path, event):
    target = Path(path)
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    event = dict(event)
    event["ts"] = int(time.time())
    with target.open("a") as stream:
        stream.write(json.dumps(event, sort_keys=True) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def unit_active(unit):
    try:
        result = subprocess.run(["systemctl", "show", unit, "-p", "ActiveState", "--value"],
                                capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return False
    return result.returncode == 0 and result.stdout.strip() in {"active", "activating"}


def run_dispatch(args):
    enabled = Path(args.enabled_file)
    if not enabled.exists():
        append_audit(args.audit_log, {"event": "disabled"})
        return 0
    lock_path = Path(args.lock_file)
    lock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with lock_path.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            append_audit(args.audit_log, {"event": "busy"})
            return 0
        try:
            inventory = read_inventory(args.config)
            if inventory["error_tasks"]:
                append_audit(args.audit_log, {"event": "hold_client_errors",
                                              "error_tasks": inventory["error_tasks"]})
                return 0
            if unit_active("ptool-iyuu-recover.service"):
                append_audit(args.audit_log, {"event": "hold_recover_active"})
                return 0
            plan = plan_reclaim(inventory["free_bytes"], inventory["reserve_bytes"],
                                inventory["remaining_bytes"], args.headroom_bytes,
                                args.pending_cap_bytes, args.max_demand_bytes)
            if plan is None:
                append_audit(args.audit_log, {"event": "no_pressure", **inventory})
                return 0
            if not args.apply:
                append_audit(args.audit_log, {"event": "planned", **plan})
                print(json.dumps(plan, sort_keys=True))
                return 0
            demand_gib = max(1, math.ceil(plan["demand_bytes"] / GIB))
            command = [args.ptool, "--config", args.config, "--timeout", "90",
                       "--lock", "iyuu-auto-reclaim.lock", "--lock-or-exit",
                       "iyuu", "reclaim", DEFAULT_CLIENT,
                       "--demand", f"{demand_gib}GiB", "--apply",
                       "--max-bindings", str(args.max_bindings),
                       "--site-floor-count", "1", "--readd-after", "24h"]
            result = subprocess.run(command, capture_output=True, text=True,
                                    timeout=args.command_timeout)
            event = {"event": "applied" if result.returncode == 0 else "failed",
                     **plan, "returncode": result.returncode,
                     "stdout_sha256": hashlib.sha256(result.stdout.encode()).hexdigest(),
                     "stderr_sha256": hashlib.sha256(result.stderr.encode()).hexdigest()}
            append_audit(args.audit_log, event)
            if result.returncode:
                return result.returncode
            print(json.dumps(event, sort_keys=True))
            return 0
        except Exception as error:
            append_audit(args.audit_log, {"event": "hold_error",
                                          "error_type": type(error).__name__})
            return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--ptool", default="/home/workplace/ptool")
    parser.add_argument("--enabled-file", default="/root/.config/ptool/iyuu-reclaim.enabled")
    parser.add_argument("--lock-file", default="/root/.config/ptool/iyuu-reclaim.lock")
    parser.add_argument("--audit-log", default="/var/log/ptool/iyuu-reclaim.jsonl")
    parser.add_argument("--headroom-bytes", type=int, default=DEFAULT_HEADROOM)
    parser.add_argument("--pending-cap-bytes", type=int, default=None,
                        help="Optional legacy cap for pending accounting; omit to protect all unfinished bytes")
    parser.add_argument("--max-demand-bytes", type=int, default=DEFAULT_MAX_DEMAND)
    parser.add_argument("--max-bindings", type=int, default=2)
    parser.add_argument("--command-timeout", type=int, default=150)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if args.max_bindings < 1 or args.command_timeout < 1:
        parser.error("invalid reclaim limits")
    return run_dispatch(args)


if __name__ == "__main__":
    raise SystemExit(main())
