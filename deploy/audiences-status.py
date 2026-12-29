"""Audiences local qBittorrent adapter. The scheduler delegates site access to ptool only for a refill."""
import argparse
import ast
import json
import fcntl
import os
import subprocess
import time
from pathlib import Path
from urllib.parse import urlsplit


CATEGORY = "assessment-audiences"
TAGS = {"site:audiences", "_retention", "nodel", "audiences-official"}
TIB = 1 << 40
CACHE = Path("/var/lib/ptool-qb-inventory/inventory.json")
CACHE_MAX_AGE = 900


def official_row_reason(row):
    """Return the conservative accounting reason for one local task."""
    tags = {t.strip() for t in str(row.get("tags", "")).split(",") if t.strip()}
    if row.get("category") != CATEGORY:
        return "wrong_category"
    if not TAGS <= tags:
        return "missing_required_tags"
    if row.get("state") not in {"uploading", "stalledUP", "forcedUP"}:
        return "not_active_seeding"
    total = row.get("total_size")
    completed = row.get("completed")
    if type(total) is not int or total <= 0:
        return "invalid_size"
    if type(completed) is not int or row.get("progress") != 1 or completed < total:
        return "incomplete"
    if urlsplit(str(row.get("tracker", ""))).hostname not in {
            "t.audiences.me", "tracker.cinefiles.info"}:
        return "unverified_tracker"
    if not str(row.get("hash", "")).strip():
        return "missing_hash"
    return "counted"


def report(rows):
    seen = set()
    size = 0
    uncounted_tasks = 0
    uncounted_bytes = 0
    reasons = {}
    for row in rows:
        reason = official_row_reason(row)
        key = str(row.get("hash", "")).strip().lower()
        if reason == "counted" and key in seen:
            reason = "duplicate_hash"
        if reason == "counted":
            seen.add(key)
            size += row["total_size"]
        else:
            uncounted_tasks += 1
            if reason != "duplicate_hash" and type(row.get("total_size")) is int and row["total_size"] > 0:
                uncounted_bytes += row["total_size"]
        bucket = reasons.setdefault(reason, {"tasks": 0, "bytes": 0})
        bucket["tasks"] += 1
        if reason != "duplicate_hash" and type(row.get("total_size")) is int and row["total_size"] > 0:
            bucket["bytes"] += row["total_size"]
    pool = dict(target_bytes=2*TIB, counted_tasks=len(seen), counted_bytes=size,
                gap_bytes=max(0, 2*TIB-size), uncounted_tasks=uncounted_tasks,
                uncounted_bytes=uncounted_bytes, uncounted_reasons=reasons)
    return dict(local_candidates=len(rows), active_official_tagged=len(seen),
                active_bytes=size, official_pool_target_bytes=2*TIB,
                gap_to_2_TiB_bytes=max(0, 2*TIB-size), official_pool=pool,
                # This adapter only observes qBittorrent. Site accounting is
                # delegated to the ptool assessment command below.
                site_verified=None,
                site_verification="delegated_to_ptool_assessment")


def guard_trial(rows, trial, now, api):
    for r in rows:
        if (r["hash"] == trial["hash"] and r["category"] == CATEGORY
                and TAGS <= set(t.strip() for t in r["tags"].split(","))
                and now >= trial["free_until"] - 3 * 3600
                and r["progress"] < 1 and r["amount_left"] > 0
                and r["state"] in {"downloading", "stalledDL", "queuedDL", "forcedDL"}):
            api("torrents/stop", {"hashes": r["hash"]})



def guard_promotions(rows, now, api):
    prefix = "audiences-free-until-"
    for row in rows:
        deadlines = [int(tag[len(prefix):]) for tag in map(str.strip, row["tags"].split(","))
                     if tag.startswith(prefix) and tag[len(prefix):].isdigit()]
        if deadlines and "_assessment" in set(map(str.strip, row["tags"].split(","))):
            guard_trial([row], dict(hash=row["hash"], free_until=min(deadlines)), now, api)


def needs_refill(rows, now):
    # The official pool commitment is a hard floor.  Once the local evidence
    # already reaches it, do not reserve a new assessment lease or spend a
    # site metadata request merely because the category has spare capacity.
    required = ("hash", "category", "tags", "state", "total_size", "completed", "progress", "tracker")
    if rows and all(all(key in row for key in required) for row in rows):
        if report(rows)["gap_to_2_TiB_bytes"] == 0:
            return False
    pending = [r for r in rows if r["progress"] < 1 or r["amount_left"] > 0]
    stalled = sum(r["state"] == "stalledDL" and r["dlspeed"] == 0
                  and "audiences-official" in set(map(str.strip, r["tags"].split(",")))
                  and r["added_on"] > 0 and now - max(r["added_on"], r["last_activity"]) >= 900
                  for r in pending)
    return (len(pending) < min(6, 4 + stalled) and len(rows) < 500
            and sum(r["amount_left"] for r in pending) + (512 << 20) <= 128 << 30
            and sum(r["total_size"] for r in rows) + (512 << 20) <= 2151 << 30)


def reserve_writer_lease():
    """Reserve the bounded assessment window only after local demand checks."""
    command = ["/usr/bin/python3", "-B",
               "/usr/local/lib/ptool-allocation-shadow/resource_admission.py", "reserve",
               "--config", "/root/.config/ptool/ptool.toml",
               "--lease-id", "writer-audiences-assessment", "--owner", "assessment",
               "--site", "audiences", "--purpose", "newcomer-assessment",
               "--bytes", str(128 * (1 << 30)), "--ttl", "1800",
               "--selector-category", CATEGORY, "--selector-tags", "site:audiences"]
    result = subprocess.run(command, capture_output=True, text=True, timeout=90)
    if result.stdout.strip():
        print(result.stdout.strip(), flush=True)
    if result.returncode:
        print("Resource admission hold: assessment lease unavailable", flush=True)
        return False
    return True


def guard_locked(rows, trials, api, path, wait=90):
    def check(items, action):
        now = time.time()
        guard_promotions(items, now, action)
        for trial in trials:
            guard_trial(items, trial, now, action)

    # Plan without a lock. Repeat from fresh qB state before any stop.
    due = []
    check(rows, lambda _, data: due.append(data))
    if not due:
        return rows
    with path.open("a") as lock:
        until = time.monotonic() + wait
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= until:
                    raise SystemExit("Expiry guard timed out waiting for client-local.lock")
                time.sleep(.2)
        current = api("torrents/info", category=CATEGORY)
        check(current, api)
        return api("torrents/info", category=CATEGORY)


def rate_hold(path, now):
    if not path.exists():
        return False
    rate = json.loads(path.read_text())
    if rate["since"] <= 0 or rate["until"] < 0:
        raise ValueError("Invalid Audiences rate state")
    attempts = sum(t > now - 3600 for t in rate["attempts"])
    print(f"Audiences metadata attempts last hour={attempts} total={rate['total']} limits={rate['limits']}", flush=True)
    if rate["until"] > now:
        end = time.strftime("%F %T %Z", time.localtime(rate["until"]))
        print(f"Audiences cooldown until {end} ({rate['reason']})", flush=True)
        return True
    return False


def read_cached_rows():
    """Read the shared qB inventory when it is fresh, otherwise hold."""
    if not CACHE.exists():
        return None
    document = json.loads(CACHE.read_text())
    if document.get("schema_version") != 1 or document.get("full_update") is not True:
        raise RuntimeError("shared qB inventory is incomplete")
    observed = document.get("observed_at")
    now = int(time.time())
    if type(observed) is not int or observed < 0 or now < observed or now - observed > CACHE_MAX_AGE:
        raise RuntimeError("shared qB inventory is stale")
    torrents = document.get("torrents")
    if not isinstance(torrents, dict):
        raise RuntimeError("shared qB inventory is invalid")
    return [row for row in torrents.values() if row.get("category") == CATEGORY]


def expiry_guard_needed(rows, trials, now):
    due = []
    guard_promotions(rows, now, lambda _, data: due.append(data))
    for trial in trials:
        guard_trial(rows, trial, now, lambda _, data: due.append(data))
    return bool(due)


def read_live_rows(values, args, trials):
    import requests
    base = values["url"].rstrip("/")
    with requests.Session() as session:
        session.trust_env = False
        session.headers["Referer"] = base + "/"

        def api(path, data=None, **params):
            res = session.request("GET" if data is None else "POST", base + "/api/v2/" + path,
                                  params=params, data=data, timeout=(5, 45), allow_redirects=False)
            if res.status_code != 200:
                raise SystemExit(f"{path} failed ({res.status_code})")
            return res.json() if data is None else res.text

        if api("auth/login", dict(username=values["username"], password=values["password"])).strip() != "Ok.":
            raise SystemExit("Local login failed")
        try:
            if args.init:
                if CATEGORY not in api("torrents/categories"):
                    api("torrents/createCategory", dict(category=CATEGORY, savePath=""))
                missing = TAGS.difference(api("torrents/tags"))
                if missing:
                    api("torrents/createTags", dict(tags=",".join(sorted(missing))))
            if CATEGORY not in api("torrents/categories") or TAGS.difference(api("torrents/tags")):
                raise SystemExit("Missing category or tags")
            rows = api("torrents/info", category=CATEGORY)
            if args.guard_trial:
                rows = guard_locked(rows, trials, api,
                                    Path("/root/.config/ptool/client-local.lock"))
            return rows
        finally:
            api("auth/logout", {})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--init", action="store_true", help="create missing category and tags")
    parser.add_argument("--guard-trial", type=Path)
    parser.add_argument("--schedule", action="store_true")
    args = parser.parse_args()
    if args.schedule and (args.init or not args.guard_trial):
        parser.error("--schedule requires --guard-trial and excludes --init")
    config = Path("/root/.config/ptool/ptool.toml").read_text()
    block = config.split("[[clients]]", 1)[1].split("[[", 1)[0]
    values = {}
    for line in block.splitlines():
        key, _, value = line.partition("=")
        if key.strip() in ("name", "type", "url", "username", "password"):
            values[key.strip()] = ast.literal_eval(value.strip())
    base = values["url"].rstrip("/")
    if (values["name"], values["type"], base) != ("local", "qbittorrent", "http://localhost:8085"):
        raise SystemExit("Unexpected local client configuration")
    trials = []
    if args.guard_trial:
        loaded = json.loads(args.guard_trial.read_text())
        trials = loaded if isinstance(loaded, list) else [loaded]
    rows = None if args.init else read_cached_rows()
    used_cache = rows is not None
    if rows is not None and args.guard_trial and expiry_guard_needed(rows, trials, time.time()):
        rows = None
        used_cache = False
    if rows is None:
        rows = read_live_rows(values, args, trials)
    result = report(rows)
    result["inventory_source"] = "shared_cache" if used_cache else "direct_qb"
    result["incomplete"] = [dict(state=r["state"], downloaded=r["downloaded"],
                                 uploaded=r["uploaded"], progress=r["progress"],
                                 tracker_active=bool(r["tracker"])) for r in rows if r["progress"] < 1]
    print(json.dumps(result), flush=True)
    if args.schedule:
        if rate_hold(Path("/root/.config/ptool/audiences-rate.json"), time.time()):
            return
        if not needs_refill(rows, time.time()):
            print("Local capacity full; skipping assessment and client lock")
            return
        if not reserve_writer_lease():
            return
        binary = "/usr/local/bin/ptool-audiences"
        os.execv(binary, [binary, "--config", "/root/.config/ptool/ptool.toml",
                          "assessment", "local", "audiences", "--timeout", "40",
                          "--max-pages", "1", "--metadata-timeout", "60s",
                          "--lock-wait", "12m", "--after-assessment", "hold"])


if __name__ == "__main__":
    main()
