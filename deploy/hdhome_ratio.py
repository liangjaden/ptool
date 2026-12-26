"""Read-only HDHome seeding-time projection. No torrent or client commands."""
import datetime as dt
import html
import json
import re
import sys
import math
import os
import tempfile
from pathlib import Path

CST = dt.timezone(dt.timedelta(hours=8))


def analyze(text, now):
    def fields(pattern):
        matches = list(re.finditer(pattern, text))
        if len(matches) != 1:
            raise ValueError("missing or ambiguous HDHome field")
        return matches[0].groups()

    def duration(label):
        days, hours, minutes, seconds = map(int, fields(label + r"\s*[:：]\s*(\d+)天\s*(\d+):(\d+):(\d+)"))
        if hours > 23 or minutes > 59 or seconds > 59:
            raise ValueError("invalid duration")
        return days*86400 + hours*3600 + minutes*60 + seconds

    seed = duration("做种时间")
    down = duration("下载时间")
    ratio = float(fields(r"做种/下载时间比率\s*[:：]\s*([\d.]+)")[0])
    if down <= 0 or abs(seed/down - ratio) > .002:
        raise ValueError("inconsistent seeding ratio")
    active, pending = map(int, fields(r"当前活动\s*[:：]\s*(\d+)\s+(\d+)"))
    hr = int(fields(r"我的HR\s*[:：]\s*(\d+)")[0])
    deadline, goal = fields(r"考核信息\s*期限\s*(\d{4}-\d\d-\d\d \d\d:\d\d).*?做种率\s+(\d+)")
    end = dt.datetime.strptime(deadline, "%Y-%m-%d %H:%M").replace(tzinfo=CST)
    left = max(0, (end-now).total_seconds())

    def eta(target):
        if seed >= target*down:
            return "ratio_met"
        gain = active-target*pending
        if gain <= 0:
            return "not_reachable_at_current_activity"
        return (now+dt.timedelta(seconds=(target*down-seed)/gain)).isoformat(timespec="minutes")

    goal = int(goal)
    safe = end - dt.timedelta(days=7)
    horizon = (safe-now).total_seconds()
    if goal <= 0:
        raise ValueError("invalid exam goal")
    safe_ratio = (seed+active*max(0, horizon))/(down+pending*max(0, horizon))
    limit = math.floor(((seed+active*horizon)/goal-down)/horizon) if horizon > 0 else 0
    projected = (seed+active*left)/(down+pending*left)
    risk = ("deadline_risk" if projected < goal else
            "buffer_risk" if safe_ratio < goal else "on_track")
    return dict(observed_at=int(now.timestamp()), deadline_epoch=int(end.timestamp()),
                safe_by=safe.isoformat(timespec="minutes"), safety_ratio=round(safe_ratio, 3),
                max_average_downloads=max(0, limit), risk=risk,
                site_ratio=ratio, goal=goal, deadline_cst=deadline, seeding=active,
                downloading=pending, hr=hr, seed_seconds=seed, download_seconds=down,
                projected_ratio=round(projected, 3),
                eta_goal=eta(int(goal)), eta_safety=eta(35),
                eta_goal_with_one_download=eta_one(seed, down, int(goal), active, now),
                other_passed=all(re.search(label+r"\s*[:：]\s*已通过", text)
                                 for label in ("上传量", "下载量", "做种积分")))


def eta_one(seed, down, goal, active, now):
    if active <= goal:
        return None
    return (now+dt.timedelta(seconds=max(0, goal*down-seed)/(active-goal))).isoformat(timespec="minutes")


def save_observation(report, path):
    history = []
    if path.exists():
        old = json.loads(path.read_text())
        if old["deadline_epoch"] == report["deadline_epoch"]:
            history = [sample for sample in old["history"]
                       if 0 < report["observed_at"]-sample[0] <= 26*3600]
    if history and report["observed_at"]-history[0][0] >= 86400:
        sample = max(x for x in history if report["observed_at"]-x[0] >= 86400)
        elapsed = report["observed_at"]-sample[0]
        gains = [report[key]-sample[i] for i, key in enumerate(("seed_seconds", "download_seconds"), 1)]
        if min(gains) >= 0:
            left = max(0, report["deadline_epoch"]-report["observed_at"])
            forecast = ((report["seed_seconds"]+left*gains[0]/elapsed) /
                        (report["download_seconds"]+left*gains[1]/elapsed))
            report["trend_projection"] = round(forecast, 3)
            report["trend_warning"] = forecast < report["goal"]
    if not history or report["observed_at"]-history[-1][0] >= 300:
        history.append([report[k] for k in ("observed_at", "seed_seconds", "download_seconds")])
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", delete=False) as f:
        json.dump(dict(report, history=history), f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


def main():
    import requests
    import tomli
    uid = sys.argv[1]
    if not uid.isdigit():
        raise ValueError("invalid profile")
    with open("/root/.config/ptool/ptool.toml", "rb") as f:
        site, = [s for s in tomli.load(f)["sites"] if s.get("name") == "hdhome"]
    if site["url"].rstrip("/") != "https://hdhome.org":
        raise ValueError("invalid site")
    with requests.Session() as session:
        session.trust_env = False
        response = session.get("https://hdhome.org/userdetails.php", params={"id": uid},
                               headers={"Cookie": site["cookie"]}, allow_redirects=False, timeout=(15, 45))
        if response.status_code != 200:
            raise ValueError("profile unavailable")
        raw = response.content.decode("utf-8")
        if "myhr.php?hrtype=2&amp;userid="+uid+'"' not in raw:
            raise ValueError("wrong profile")
        raw = re.sub(r"<(script|style)\b.*?</\1>", "", raw, flags=re.S)
        text = " ".join(html.unescape(re.sub("<[^>]+>", " ", raw)).split())
        report = analyze(text, dt.datetime.now(CST))
        save_observation(report, Path("/root/.config/ptool/hdhome-time.json"))
        print(json.dumps(report))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        sys.exit("HDHome observation unavailable: " + type(exc).__name__)
