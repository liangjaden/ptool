#!/usr/bin/env python3
"""Coordinate bounded writer admission with the shared qB inventory.

This helper is intentionally small and fail-closed.  A writer reserves an
upper bound before it can submit qB writes.  The periodic reconciler replaces
that bound with the unfinished bytes observed for tasks created by the run and
releases the lease once the work is complete.  It never edits qBittorrent.
"""

import argparse
import contextlib
import fcntl
import json
import os
from pathlib import Path
import re
import time

try:
    import tomllib
except ImportError:  # pragma: no cover
    import tomli as tomllib

try:
    from resource_lease import CapacityError, LeaseError, LeaseStore
except ImportError:  # pragma: no cover - direct production path is beside the module
    from .resource_lease import CapacityError, LeaseError, LeaseStore


DEFAULT_CACHE = Path("/var/lib/ptool-qb-inventory/inventory.json")
DEFAULT_DB = Path("/var/lib/ptool-allocation-shadow/resource-leases.db")
DEFAULT_LOG = Path("/var/log/ptool/resource-admission.jsonl")
DEFAULT_MAX_AGE = 900
DEFAULT_TTL = 1800
DEFAULT_GRACE = 600


def parse_size(value):
    if type(value) is int:
        if value < 0:
            raise ValueError("invalid size")
        return value
    if not isinstance(value, str):
        raise ValueError("invalid size")
    match = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([KMGTPE]?)(?:iB|B)\s*",
                         value, re.I)
    if not match:
        raise ValueError("invalid size")
    return int(float(match.group(1)) * (1024 ** " KMGTPE".index(match.group(2).upper())))


def load_config(config_path):
    config = tomllib.loads(Path(config_path).read_text())
    clients = [item for item in config.get("clients", [])
               if item.get("name") == "local" and item.get("type") == "qbittorrent"]
    if len(clients) != 1:
        raise ValueError("expected one local qBittorrent client")
    reserve = parse_size(clients[0].get("brushMinDiskSpace", "0B"))
    return {"reserve_bytes": reserve}


def load_inventory(path, now=None, max_age=DEFAULT_MAX_AGE):
    document = json.loads(Path(path).read_text())
    if document.get("schema_version") != 1 or document.get("full_update") is not True:
        raise ValueError("shared qB inventory is incomplete")
    observed = document.get("observed_at")
    now = int(time.time()) if now is None else now
    if type(observed) is not int or observed < 0 or now < observed or now - observed > max_age:
        raise ValueError("shared qB inventory is stale")
    state = document.get("server_state")
    free = state.get("free_space_on_disk") if isinstance(state, dict) else None
    if type(free) is not int or free < 0:
        raise ValueError("shared qB free space is unknown")
    torrents = document.get("torrents")
    if not isinstance(torrents, dict):
        raise ValueError("shared qB inventory is invalid")
    remaining = 0
    rows = []
    for item in torrents.values():
        if not isinstance(item, dict):
            raise ValueError("shared qB torrent row is invalid")
        left = item.get("amount_left")
        if type(left) is not int or left < 0:
            raise ValueError("shared qB unfinished size is invalid")
        remaining += left
        rows.append(item)
    return dict(observed_at=observed, free_bytes=free, remaining_bytes=remaining,
                torrents=rows, rid=document.get("rid"))


@contextlib.contextmanager
def client_lock(config_path, timeout=60):
    path = Path(config_path).with_name("client-local.lock")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with path.open("a") as handle:
        deadline = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("client-local.lock unavailable")
                time.sleep(.2)
        try:
            yield handle
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def append_audit(path, event):
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    record = dict(event)
    record["ts"] = int(time.time())
    with path.open("a") as stream:
        stream.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def tags(row):
    return {tag.strip() for tag in str(row.get("tags", "")).split(",") if tag.strip()}


def selected_rows(lease, rows):
    metadata = lease.get("metadata") or {}
    category = metadata.get("selector_category")
    raw_required = metadata.get("selector_tags", [])
    if not isinstance(category, (str, type(None))) or not isinstance(raw_required, list):
        return None
    required = set(item for item in raw_required if isinstance(item, str))
    # qB's added_on is the only stable per-run marker exposed by the shared
    # inventory.  Missing or malformed markers are held instead of guessed.
    created = lease.get("created_at")
    if type(created) is not int or created < 0:
        return None
    result = []
    for row in rows:
        if category is not None and row.get("category") != category:
            continue
        if required and not required <= tags(row):
            continue
        added = row.get("added_on")
        if type(added) is not int or added < created - 10:
            continue
        result.append(row)
    return result


def reserve(args):
    if args.bytes <= 0 or args.ttl <= 0:
        raise ValueError("invalid lease bounds")
    if getattr(args, "require_site_enabled", False):
        reports = sorted(Path("/var/lib/ptool-allocation-shadow").glob("20*.json"))
        if not reports:
            append_audit(args.audit_log, {"event": "hold_site_gate",
                                          "site": args.site, "reason": "missing_allocation_shadow"})
            print(json.dumps({"event": "hold", "reason": "missing_allocation_shadow"}, sort_keys=True))
            raise LeaseError("site executor is not enabled: missing allocation shadow")
        try:
            plan = json.loads(reports[-1].read_text())
            age = int(time.time()) - int(plan["observed_at"])
            allocation = plan.get("allocation") or {}
            policy = allocation.get("executor_policy", {}).get(args.site)
            enabled = isinstance(policy, dict) and policy.get("enabled") is True
            paused = args.site in allocation.get("paused_sites", [])
            if age < 0 or age > 7200 or paused or not enabled:
                append_audit(args.audit_log, {"event": "hold_site_gate",
                                              "site": args.site,
                                              "reason": "site_executor_not_enabled"})
                print(json.dumps({"event": "hold", "reason": "site_executor_not_enabled"}, sort_keys=True))
                raise LeaseError("site executor is not enabled")
        except LeaseError:
            raise
        except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError):
            append_audit(args.audit_log, {"event": "hold_site_gate",
                                          "site": args.site, "reason": "invalid_allocation_shadow"})
            print(json.dumps({"event": "hold", "reason": "invalid_allocation_shadow"}, sort_keys=True))
            raise LeaseError("site executor is not enabled: invalid allocation shadow")
    selector_tags = sorted({item.strip() for item in args.selector_tags.split(",") if item.strip()})
    with client_lock(args.config, args.lock_timeout):
        cfg = load_config(args.config)
        inventory = load_inventory(args.cache, max_age=args.max_age)
        with LeaseStore(args.db) as store:
            capacity = inventory["free_bytes"] - cfg["reserve_bytes"] - inventory["remaining_bytes"]
            if capacity < 0:
                raise CapacityError("current qB headroom is already below reserve")
            metadata = {"selector_category": args.selector_category or None,
                        "selector_tags": selector_tags,
                        "planned_bytes": args.bytes,
                        "inventory_rid": inventory.get("rid")}
            lease = store.reserve(args.lease_id, args.owner, args.volume, args.bytes,
                                  args.ttl, site=args.site, purpose=args.purpose,
                                  capacity_bytes=capacity, metadata=metadata)
    append_audit(args.audit_log, {"event": "reserved", "lease_id": args.lease_id,
                                  "owner": args.owner, "site": args.site,
                                  "purpose": args.purpose, "bytes": lease["bytes"],
                                  "capacity_bytes": capacity})
    print(json.dumps({"event": "reserved", "lease_id": lease["lease_id"],
                      "bytes": lease["bytes"], "expires_at": lease["expires_at"]},
                     ensure_ascii=False, sort_keys=True))


def reconcile(args):
    with client_lock(args.config, args.lock_timeout):
        inventory = load_inventory(args.cache, max_age=args.max_age)
        cfg = load_config(args.config)
        with LeaseStore(args.db) as store:
            capacity = inventory["free_bytes"] - cfg["reserve_bytes"] - inventory["remaining_bytes"]
            rows = []
            for lease in store.active():
                matched = selected_rows(lease, inventory["torrents"])
                if matched is None:
                    append_audit(args.audit_log, {"event": "hold_invalid_selector",
                                                  "lease_id": lease["lease_id"]})
                    continue
                age = int(time.time()) - lease["created_at"]
                if not matched:
                    if age >= args.grace:
                        store.release(lease["lease_id"])
                        rows.append({"lease_id": lease["lease_id"], "event": "released_no_task"})
                    else:
                        rows.append({"lease_id": lease["lease_id"], "event": "grace", "age": age})
                    continue
                unfinished = 0
                valid = True
                for row in matched:
                    left = row.get("amount_left")
                    if type(left) is not int or left < 0:
                        valid = False
                        break
                    unfinished += left
                if not valid:
                    append_audit(args.audit_log, {"event": "hold_invalid_task",
                                                  "lease_id": lease["lease_id"]})
                    continue
                if unfinished == 0:
                    store.release(lease["lease_id"])
                    rows.append({"lease_id": lease["lease_id"], "event": "released_complete"})
                    continue
                try:
                    updated = store.resize(lease["lease_id"], unfinished,
                                           capacity_bytes=max(0, capacity))
                except (LeaseError, CapacityError) as error:
                    append_audit(args.audit_log, {"event": "hold_resize",
                                                  "lease_id": lease["lease_id"],
                                                  "error_type": type(error).__name__})
                    continue
                rows.append({"lease_id": lease["lease_id"], "event": "resized",
                             "bytes": updated["bytes"], "tasks": len(matched)})
            result = {"event": "reconciled", "leases": rows,
                      "inventory_rid": inventory.get("rid")}
    append_audit(args.audit_log, result)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))


def release(args):
    with LeaseStore(args.db) as store:
        changed = store.release(args.lease_id)
    append_audit(args.audit_log, {"event": "released_manual", "lease_id": args.lease_id,
                                  "changed": changed})
    print(json.dumps({"event": "released_manual", "lease_id": args.lease_id,
                      "changed": changed}, sort_keys=True))


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("command", choices=("reserve", "reconcile", "release"))
    p.add_argument("--config", type=Path, default=Path("/root/.config/ptool/ptool.toml"))
    p.add_argument("--cache", type=Path, default=DEFAULT_CACHE)
    p.add_argument("--db", type=Path, default=DEFAULT_DB)
    p.add_argument("--audit-log", type=Path, default=DEFAULT_LOG)
    p.add_argument("--max-age", type=int, default=DEFAULT_MAX_AGE)
    p.add_argument("--lock-timeout", type=int, default=60)
    p.add_argument("--lease-id", default="")
    p.add_argument("--owner", default="")
    p.add_argument("--volume", default="data")
    p.add_argument("--site", default="")
    p.add_argument("--purpose", default="")
    p.add_argument("--bytes", type=int, default=0)
    p.add_argument("--ttl", type=int, default=DEFAULT_TTL)
    p.add_argument("--selector-category", default="")
    p.add_argument("--selector-tags", default="")
    p.add_argument("--grace", type=int, default=DEFAULT_GRACE)
    p.add_argument("--require-site-enabled", action="store_true")
    return p


def main():
    args = parser().parse_args()
    if args.max_age < 0 or args.lock_timeout < 1 or args.grace < 0:
        raise SystemExit("invalid timing bound")
    if args.command == "reserve":
        if not args.lease_id or not args.owner or not args.site or not args.purpose:
            raise SystemExit("reserve requires lease id, owner, site and purpose")
        reserve(args)
    elif args.command == "reconcile":
        reconcile(args)
    else:
        if not args.lease_id:
            raise SystemExit("release requires lease id")
        release(args)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, LeaseError, CapacityError, json.JSONDecodeError) as error:
        print(json.dumps({"event": "hold", "error_type": type(error).__name__}, sort_keys=True))
        raise SystemExit(1)
