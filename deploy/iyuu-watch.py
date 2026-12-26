"""Read-only qB monitoring for one foreground IYUU batch on the PT server."""
import ast
import json
import re
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit

import requests


def split_tags(value):
    """Parse qBittorrent's comma-separated tag field independently of spacing."""
    return [tag.strip() for tag in str(value or "").split(",") if tag.strip()]


def summarize(rows):
    active = {"stalledUP", "uploading", "forcedUP"}
    return {
        "time": time.strftime("%F %T"),
        "count": len(rows),
        "seeding": sum(t["state"] in active for t in rows),
        "states": dict(Counter(t["state"] for t in rows)),
        "pending": sum("_xseed_pending" in split_tags(t["tags"]) for t in rows),
        "tracker_missing": sum(t["state"] in active and not t["tracker"] for t in rows),
        "logical_gib": round(sum(t["size"] for t in rows) / 2**30, 2),
        "downloaded": sum(t["downloaded"] for t in rows),
        "uploaded": sum(t["uploaded"] for t in rows),
        "sites": dict(Counter(tag[5:] for t in rows for tag in split_tags(t["tags"]) if tag.startswith("site:"))),
    }


def read(tags):
    conf = Path("/root/.config/ptool/ptool.toml").read_text()
    block = next(b for b in re.split(r"(?m)^\[\[", conf)
                 if re.search(r"""(?m)^name *= *['"]local['"]""", b))

    def field(key):
        return ast.literal_eval(re.search(r"(?m)^" + key + r" *= *(.*)", block)[1])

    url = field("url").rstrip("/") + "/api/v2/"
    if urlsplit(url).hostname not in {"localhost", "127.0.0.1", "::1"}:
        raise ValueError("Expected local qB")
    with requests.Session() as q:
        q.trust_env = False
        q.post(url + "auth/login", data=dict(username=field("username"), password=field("password")),
               timeout=10, allow_redirects=False).raise_for_status()
        rows = {}
        for tag in tags:
            response = q.get(url + "torrents/info", params={"tag": tag}, timeout=20, allow_redirects=False)
            response.raise_for_status()
            for t in response.json():
                if tag in split_tags(t["tags"]):
                    rows[t["hash"]] = t
        return summarize(list(rows.values()))


if __name__ == "__main__":
    unit, *tags = sys.argv[1:]
    while True:
        running = subprocess.run(["systemctl", "is-active", "--quiet", unit]).returncode == 0
        try:
            result = read(tags)
            result["running"] = running
            print(json.dumps(result, ensure_ascii=False), flush=True)
        except Exception as exc:
            print(json.dumps({"error": type(exc).__name__, "running": running}), flush=True)
        if not running:
            break
        time.sleep(120)
