#!/usr/bin/env python3
"""Maintain one validated local qBittorrent inventory snapshot.

The cache is deliberately read-only from qB's point of view.  A single writer
refreshes it under the same client-local lock used by mutating workers.  Later
observers can consume the materialized snapshot instead of serializing a full
17k-task response for every module.
"""

import argparse
import contextlib
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import tempfile
import time
from urllib.parse import unquote, urlsplit, urlunsplit

try:
    import tomllib
except ImportError:  # pragma: no cover - Python 3.10 compatibility
    import tomli as tomllib


SCHEMA_VERSION = 1


def parse_local_client(config_path):
    """Read one local qB client without returning credentials to callers."""
    config = tomllib.loads(Path(config_path).read_text())
    clients = [item for item in config.get("clients", [])
               if item.get("name") == "local"]
    if len(clients) != 1 or clients[0].get("type") != "qbittorrent":
        raise ValueError("expected one local qBittorrent client")
    item = clients[0]
    raw = str(item.get("url", ""))
    parsed = urlsplit(raw)
    if parsed.scheme not in {"http", "https"} or parsed.hostname not in {
            "localhost", "127.0.0.1", "::1"}:
        raise ValueError("inventory cache accepts only local qBittorrent")
    base = urlunsplit((parsed.scheme, parsed.netloc, parsed.path.rstrip("/") + "/",
                       "", ""))
    return {
        "name": "local",
        "type": "qbittorrent",
        "base": base,
        "username": item.get("username") or unquote(parsed.username or ""),
        "password": item.get("password") or unquote(parsed.password or ""),
    }


def _torrent_map(value):
    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            if not isinstance(item, dict):
                raise ValueError("invalid qB torrent row")
            row = dict(item)
            row.setdefault("hash", str(key))
            digest = str(row.get("hash", "")).strip().lower()
            if not digest:
                raise ValueError("qB torrent row has no hash")
            row["hash"] = digest
            result[digest] = row
        return result
    if isinstance(value, list):
        result = {}
        for item in value:
            if not isinstance(item, dict):
                raise ValueError("invalid qB torrent row")
            row = dict(item)
            digest = str(row.get("hash", "")).strip().lower()
            if not digest:
                raise ValueError("qB torrent row has no hash")
            row["hash"] = digest
            result[digest] = row
        return result
    raise ValueError("invalid qB torrent collection")


def validate_payload(payload):
    if not isinstance(payload, dict):
        raise ValueError("invalid qB sync response")
    if type(payload.get("full_update")) is not bool:
        raise ValueError("qB sync response has no full_update flag")
    torrents = _torrent_map(payload.get("torrents", {}))
    removed = payload.get("torrents_removed", [])
    if removed is None:
        removed = []
    if not isinstance(removed, list) or any(not isinstance(item, str) for item in removed):
        raise ValueError("invalid qB removed torrent list")
    server_state = payload.get("server_state")
    if server_state is not None and not isinstance(server_state, dict):
        raise ValueError("invalid qB server state")
    return dict(full_update=payload["full_update"], torrents=torrents,
                torrents_removed=[item.lower() for item in removed],
                server_state=server_state,
                rid=payload.get("rid"))


def apply_sync_delta(previous, payload):
    """Materialize a qB sync response, refusing deltas without a full base."""
    current = validate_payload(payload)
    if current["full_update"]:
        torrents = current["torrents"]
    else:
        if not isinstance(previous, dict) or previous.get("full_update") is not True:
            raise ValueError("qB delta has no validated full base")
        torrents = _torrent_map(previous.get("torrents", {}))
        for digest in current["torrents_removed"]:
            torrents.pop(digest, None)
        torrents.update(current["torrents"])
    server_state = current["server_state"] or (previous or {}).get("server_state")
    if not isinstance(server_state, dict):
        raise ValueError("qB inventory has no server state")
    free = server_state.get("free_space_on_disk")
    if type(free) is not int or free < 0:
        raise ValueError("qB inventory has unknown free space")
    rid = current["rid"]
    if rid is None and previous:
        rid = previous.get("rid")
    if type(rid) is not int or rid < 0:
        raise ValueError("qB inventory has invalid rid")
    return dict(schema_version=SCHEMA_VERSION, full_update=True, rid=rid,
                server_state=server_state, torrents=torrents,
                task_count=len(torrents), source="sync/maindata")


def validate_snapshot(snapshot, now=None, max_age=None):
    if not isinstance(snapshot, dict) or snapshot.get("schema_version") != SCHEMA_VERSION:
        raise ValueError("unsupported inventory snapshot")
    if snapshot.get("full_update") is not True:
        raise ValueError("inventory snapshot is not complete")
    torrents = _torrent_map(snapshot.get("torrents", {}))
    server_state = snapshot.get("server_state")
    if not isinstance(server_state, dict):
        raise ValueError("inventory snapshot has no server state")
    free = server_state.get("free_space_on_disk")
    if type(free) is not int or free < 0:
        raise ValueError("inventory snapshot has invalid free space")
    observed = snapshot.get("observed_at")
    if type(observed) is not int or observed < 0:
        raise ValueError("inventory snapshot has invalid timestamp")
    if max_age is not None:
        if type(max_age) is not int or max_age < 0:
            raise ValueError("invalid inventory max age")
        now = int(time.time()) if now is None else now
        if type(now) is not int or now < observed or now - observed > max_age:
            raise ValueError("inventory snapshot is stale")
    snapshot = dict(snapshot)
    snapshot["torrents"] = torrents
    snapshot["task_count"] = len(torrents)
    return snapshot


def read_snapshot(path, now=None, max_age=None):
    snapshot = json.loads(Path(path).read_text())
    return validate_snapshot(snapshot, now=now, max_age=max_age)


def write_snapshot(path, snapshot):
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    payload = json.dumps(snapshot, ensure_ascii=False, sort_keys=True).encode()
    fd, name = tempfile.mkstemp(prefix=".inventory-", dir=path.parent)
    pending = Path(name)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(pending, path)
    finally:
        if pending.exists():
            pending.unlink()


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


def refresh(config_path, output, force_full=False, session_factory=None):
    """Refresh one snapshot.  A failed refresh leaves the previous file intact."""
    import requests

    client = parse_local_client(config_path)
    output = Path(output)
    previous = None
    if output.exists() and not force_full:
        try:
            previous = read_snapshot(output)
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            previous = None
    factory = session_factory or requests.Session
    with factory() as session:
        session.trust_env = False
        session.headers["Referer"] = client["base"]
        login = session.post(client["base"] + "api/v2/auth/login",
                             data={"username": client["username"],
                                   "password": client["password"]},
                             timeout=(4, 30), allow_redirects=False)
        login.raise_for_status()
        if login.text.strip() != "Ok.":
            raise ValueError("qB authentication failed")
        rid = 0 if previous is None or force_full else previous["rid"]
        response = session.get(client["base"] + "api/v2/sync/maindata",
                               params={"rid": rid}, timeout=(4, 60),
                               allow_redirects=False)
        response.raise_for_status()
        payload = validate_payload(response.json())
        if not payload["full_update"] and previous is None:
            response = session.get(client["base"] + "api/v2/sync/maindata",
                                   params={"rid": 0}, timeout=(4, 60),
                                   allow_redirects=False)
            response.raise_for_status()
            payload = validate_payload(response.json())
        materialized = apply_sync_delta(previous, payload)
    now = int(time.time())
    materialized.update(observed_at=now,
                        observed_at_iso=dt.datetime.fromtimestamp(
                            now, dt.timezone.utc).isoformat(),
                        client={"name": client["name"], "type": client["type"]})
    materialized = validate_snapshot(materialized, now=now)
    write_snapshot(output, materialized)
    return materialized


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--force-full", action="store_true")
    parser.add_argument("--lock-timeout", type=int, default=60)
    args = parser.parse_args()
    if args.lock_timeout < 1:
        parser.error("invalid lock timeout")
    with client_lock(args.config, args.lock_timeout):
        result = refresh(args.config, args.output, args.force_full)
    print(json.dumps({"observed_at": result["observed_at"],
                      "rid": result["rid"],
                      "task_count": result["task_count"]}, sort_keys=True))


if __name__ == "__main__":
    main()
