#!/usr/bin/python3
"""Single local qB instance. No credentials or tracker URLs in reports."""
import ast
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time
from urllib.parse import urlsplit


ROOT = Path("/root/.config/ptool")
DIR = ROOT / "iyuu-scheduled"
INITIAL = ROOT / "iyuu-20261223-200/full.log"
CACHE = Path("/var/lib/ptool-qb-inventory/inventory.json")
CACHE_MAX_AGE = 900
BIN = "/usr/local/bin/ptool-iyuu-d6697d1f1759"
BASE = [BIN, "iyuu", "xseed", "local", "--timeout", "45"]
SCAN = BASE + ["--new-only", "--include-brush", "--min-torrent-size=-1",
               "--smallest-first", "--trust-matching-pieces", "--slow",
               "--add-category", "_iyuu", "--add-tags", "iyuu-managed",
               "--check-wait", "20m", "--max-consecutive-fail", "3"]
TAGS = {"iyuu-managed", "iyuu-full-20261223", "iyuu-20261223-200"}
ACTIVE = {"stalledUP", "uploading", "forcedUP"}
HOLD = re.compile(r"AuthHold ([\w-]+)|from site ([\w-]+): .*?status[= ]40[13]\b", re.I)
REVIEW_INTERVAL = 600
RECOVERY_LOG = "recover.log"


def split_tags(value):
    """Parse qBittorrent's comma-separated tag field independently of spacing."""
    return [tag.strip() for tag in str(value or "").split(",") if tag.strip()]


def live(unit):
    answer = subprocess.check_output(["systemctl", "show", unit, "-p", "ActiveState", "--value"],
                                     text=True, timeout=15).strip()
    return answer not in ("failed", "inactive")


def rows(track=False):
    import requests
    for attempt in range(3):
        try:
            return read_rows(track) if track else read_rows()
        except (requests.Timeout, requests.ConnectionError):
            if attempt == 2:
                raise
            time.sleep(3 * (attempt + 1))


def read_cached_rows():
    """Return the shared complete inventory, or None before cache rollout."""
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
    return list(torrents.values())


def read_rows(track=False):
    import requests
    cached = read_cached_rows()
    if cached is not None:
        tasks = [t for t in cached if t.get("category") == "_iyuu" and
                 TAGS.intersection(split_tags(t.get("tags", "")))]
        if not track:
            return tasks
        with requests.Session() as q:
            q.trust_env = False
            conf = (ROOT / "ptool.toml").read_text()
            block = next(b for b in re.split(r"(?m)^\[\[", conf)
                         if re.search(r"""(?m)^name *= *['"]local['"]""", b))
            def field(k):
                return ast.literal_eval(re.search(r"(?m)^" + k + r" *= *(.*)", block)[1])
            url = field("url").rstrip("/") + "/api/v2/"
            q.trust_env = False
            q.headers["Referer"] = url.split("api/v2/", 1)[0]
            q.post(url + "auth/login", data=dict(username=field("username"),
                                                  password=field("password")),
                   timeout=(4, 30), allow_redirects=False).raise_for_status()
            check_trackers(q, url, tasks)
        return tasks
    conf = (ROOT / "ptool.toml").read_text()
    block = next(b for b in re.split(r"(?m)^\[\[", conf)
                 if re.search(r"""(?m)^name *= *['"]local['"]""", b))

    def field(k):
        return ast.literal_eval(re.search(r"(?m)^" + k + r" *= *(.*)", block)[1])

    with requests.Session() as q:
        q.trust_env = False
        url = field("url").rstrip("/") + "/api/v2/"
        if urlsplit(url).hostname not in ("localhost", "127.0.0.1", "::1"):
            raise ValueError("local qB only")
        q.headers["Referer"] = url.split("api/v2/", 1)[0]
        before=time.monotonic()
        q.post(url+"auth/login", data=dict(username=field("username"), password=field("password")),
               timeout=(4, 30), allow_redirects=False).raise_for_status()
        logged=time.monotonic()
        res = q.get(url+"torrents/info", params={"category": "_iyuu"}, timeout=(4, 45), allow_redirects=False)
        res.raise_for_status()
        items = res.json()
        if not isinstance(items, list):
            raise RuntimeError("invalid client inventory")
        tasks=[t for t in items if t["category"] == "_iyuu" and TAGS.intersection(split_tags(t["tags"]))]
        if track:
            print("qB login_ms=%d list_ms=%d"%((logged-before)*1000,(time.monotonic()-logged)*1000),flush=True)
            check_trackers(q,url,tasks)
        return tasks


def check_trackers(q,url,tasks):
    # Bounded read-only probes. Never announce, log a tracker URL or save its message.
    old=load("tracker.json")
    now=int(time.time())
    missing={}
    for t in tasks:
        if t["state"] in ACTIVE and not t["tracker"]:
            h=t["hash"]
            missing[h]=old.get(h,dict(since=now,checked=0,status="unknown"))
    due=sorted((h for h,v in missing.items() if now-v["checked"]>=900),key=lambda h:missing[h]["checked"])
    for h in due[:4]:
        try:
            reply=q.get(url+"torrents/trackers",params={"hash":h},timeout=(3,5),allow_redirects=False)
            reply.raise_for_status()
            codes={r["status"] for r in reply.json() if r["url"].startswith(("http://","https://","udp://"))}
            status="working" if 2 in codes else "updating" if 3 in codes else "failed" if 4 in codes else "unknown"
            missing[h].update(status=status,checked=now)
        except Exception:
            break
    write("tracker.json",json.dumps(missing))


def store():
    db = sqlite3.connect(DIR / "metrics.sqlite", timeout=30)
    db.executescript("""
    CREATE TABLE IF NOT EXISTS seen(hash TEXT PRIMARY KEY, up INTEGER, down INTEGER);
    CREATE TABLE IF NOT EXISTS daily(day TEXT, site TEXT, added INTEGER, up INTEGER, down INTEGER,
                                      PRIMARY KEY(day,site));
    CREATE TABLE IF NOT EXISTS snapshots(day TEXT PRIMARY KEY, data TEXT);
    """)
    return db


def summarize(items, now, db):
    today = str(now.date())
    report = {"time": now.isoformat(timespec="seconds"), "sites": {}, "pending": 0, "alerts": 0,
              "tracker_missing": 0, "count": len(items)}
    with db:
        db.execute("BEGIN IMMEDIATE")
        old = {h: (u,d) for h,u,d in db.execute("SELECT * FROM seen")}
        for t in items:
            tags = split_tags(t["tags"])
            site = next((a[5:] for a in tags if a.startswith("site:")), "unknown")
            x = report["sites"].setdefault(site, dict(count=0,seeding=0,size=0,up=0,down=0))
            x["count"] += 1
            active = t["state"] in ACTIVE
            x["seeding"] += int(active)
            x["size"] += t["size"]
            report["pending"] += int("_xseed_pending" in tags)
            report["alerts"] += int(t["downloaded"] > 0 or t["state"] in ("error","missingFiles","downloading","forcedDL"))
            report["tracker_missing"] += int(active and not t["tracker"])
            h,u,d = t["hash"], t["uploaded"], t["downloaded"]
            x["up"] += u
            x["down"] += d
            born_today = dt.date.fromtimestamp(t["added_on"]) == now.date()
            a,b = old.get(h, (0,0) if born_today else (u,d))
            db.execute("INSERT OR REPLACE INTO seen VALUES(?,?,?)", (h,u,d))
            db.execute("""INSERT INTO daily VALUES(?,?,?,?,?) ON CONFLICT(day,site) DO UPDATE SET
                added=added+excluded.added,up=up+excluded.up,down=down+excluded.down""",
                (today,site,int(h not in old and born_today),max(0,u-a),max(0,d-b)))
        db.execute("INSERT OR REPLACE INTO snapshots VALUES(?,?)", (today,json.dumps(report)))
    return report


def write(name, body):
    tmp = DIR / (name + ".tmp")
    tmp.write_text(body)
    tmp.replace(DIR / name)


def load(name):
    path = DIR / name
    return json.loads(path.read_text()) if path.exists() else {}


def recovery_log_offset():
    path = DIR / RECOVERY_LOG
    try:
        return path.stat().st_size
    except OSError:
        return 0


def recovery_outcome(state):
    """Classify only the newly observed protected recovery output.

    Confirmed mismatches remain paused and do not authorize their own reuse.
    They are a different state from an unknown previous write, which must keep
    the whole apply lane closed until the client outcome is known.
    """
    path = DIR / RECOVERY_LOG
    try:
        offset = int(state.get("recovery_log_offset", 0))
        size = path.stat().st_size
        if offset < 0 or offset > size:
            return "unknown"
        with path.open(errors="replace") as stream:
            stream.seek(offset)
            lines = stream.readlines()
    except (OSError, TypeError, ValueError):
        return "unknown"
    if not lines:
        return "pending"
    text = "\n".join(lines)
    mismatch = any(marker in text for marker in (
        "Pending held: confirmed mismatch",
        "Pending held: prior mismatch",
        "Pending held: prior mismatch cooldown="))
    unsafe = any(marker in text for marker in (
        "InventoryUnavailable", "BatchHold ", "pause is unconfirmed",
        "Error:", "unknown; keep it paused", "failed to"))
    if mismatch and not unsafe:
        return "confirmed_mismatch_only"
    return "unknown"


def start_recovery(state):
    """Record a log boundary before starting the only permitted recovery writer."""
    state["recovery_log_offset"] = recovery_log_offset()
    state["recovery_started_at"] = int(time.time())
    write("schedule.json", json.dumps(state, ensure_ascii=False))
    subprocess.run(["systemctl", "start", "--no-block", "ptool-iyuu-recover.service"], check=True)


def show(db):
    snap = db.execute("SELECT data FROM snapshots ORDER BY day DESC LIMIT 1").fetchone()
    if not snap:
        print("暂无快照")
        return
    d = json.loads(snap[0])
    state = load("schedule.json")
    print("采样时间",d["time"]," 首批全量",(live("ptool-iyuu-full.service") or live("ptool-iyuu-resume.service") or live("ptool-iyuu-optimized.service") or (live("ptool-iyuu-split.service") or live("ptool-iyuu-pieces.service")))," 调度运行",live("ptool-iyuu-cycle.service"))
    active = DIR / ("pieces.log" if live("ptool-iyuu-pieces.service") else "split.log" if live("ptool-iyuu-split.service") else str(dt.date.today())+"-apply.log")
    if active.exists():
        from collections import Counter
        counts, stages, reasons, fetch = Counter(), Counter(), Counter(), Counter()
        with active.open(errors="replace") as stream:
            for line in stream:
                event = line.partition(" ")[0]
                if event == "TargetSkip":
                    counts["gone" if "reason=gone" in line else "permission"] += 1
                if event == "FetchFailed":
                    m = re.search(r"reason=([a-z_-]+)", line)
                    if m:
                        fetch[m[1]] += 1
                if event == "Verified":
                    counts["fast" if "matchedPieces=true" in line else "full"] += 1
                elif event == "ApplyFailed":
                    m = re.search(r"stage=([a-z-]+)", line)
                    stages[m[1] if m else "unknown"] += 1
                elif event == "FullReason":
                    m = re.search(r"reason=([a-z-]+)", line)
                    if m:
                        reasons[m[1]] += 1
                elif event == "Queue":
                    m = re.search(r"held=(\d+)", line)
                    if m:
                        counts["held"] += int(m[1])
                elif event in ("Isolated","FullDeferred","RouteRetry","RetryRecovered","DigestConflict","Missing404", "FetchFailed", "Incomplete", "QueuedFull"):
                    counts[event] += 1
        if counts["gone"] or counts["permission"]:
            print("单种跳过  馒头未找到",counts["gone"],"青蛙无权限",counts["permission"])
        if fetch:
            print("获取失败分类"," ".join(f"{k}={n}" for k,n in fetch.most_common()))
        print("日志累计快速通过",counts["fast"],"完整通过",counts["full"],"累计转完整校验",counts["QueuedFull"],"不完整",counts["Incomplete"],"404",counts["Missing404"],"获取失败",counts["FetchFailed"])
        if reasons or counts["RouteRetry"] or counts["DigestConflict"] or counts["held"]:
            print("完整校验分流", " ".join(f"{k}={n}" for k,n in reasons.most_common()) or "无",
                  "元数据重试", counts["RouteRetry"], "恢复快速", counts["RetryRecovered"],
                  "分片冲突", counts["DigestConflict"], "历史不匹配跳过", counts["held"])
        if counts["Isolated"] or counts["FullDeferred"]:
            print("已隔离",counts["Isolated"],"等待校验资源",counts["FullDeferred"])
        if stages:
            print("写入前失败", " ".join(f"{k}={n}" for k,n in stages.most_common()))
    print("站点           总数   做种    逻辑GiB     上传MiB     下载MiB")
    totals = {k:0 for k in ("count","seeding","size","up","down")}
    for site,x in sorted(d["sites"].items()) + [("TOTAL",totals)]:
        if x is not totals:
            for k in totals:
                totals[k]+=x[k]
        print(f"{site:<13} {x['count']:5} {x['seeding']:6} {x['size']/2**30:10.2f} {x['up']/2**20:11.2f} {x['down']/2**20:10.2f}")
    print("待验", d["pending"], "活跃任务未见 Tracker",d["tracker_missing"],"下载或文件异常",d["alerts"])
    tracked=load("tracker.json")
    if tracked:
        now=int(time.time())
        recent=[v["status"] for v in tracked.values() if now-v["checked"]<=1800]
        print("Tracker 连续缺失超 30 分钟",sum(now-v["since"]>=1800 for v in tracked.values()),
              "近期抽查",len(recent),"更新中",recent.count("updating"),"失败",recent.count("failed"))
    review_status=subprocess.check_output(["systemctl","show","ptool-iyuu-recover.service","-p","ActiveState","--value"],text=True,timeout=15).strip()
    print("独立复核", {"failed":"失败，需复核","inactive":"空闲"}.get(review_status,"运行中"))
    print("授权暂停", ",".join(state.get("holds",[])) or "无","最近调度", state.get("result","等待首次接管"))
    if state.get("retry_at"):
        print("下次缓存检查不早于",dt.datetime.fromtimestamp(state["retry_at"]).isoformat())
    for site,item in sorted(state.get("backlog",{}).items()):
        print(site,"上轮剩余",item["remaining"],"延后",item["deferred"],"原因",item["reason"] or "候选重试")
    print("近七日：日期 / 新增 / 增量上传 MiB / 增量下载 MiB")
    for day,n,u,v in db.execute("SELECT day,sum(added),sum(up),sum(down) FROM daily GROUP BY day ORDER BY day DESC LIMIT 7"):
        print(day,n,round(u/2**20,3),round(v/2**20,3))
    print("站点积分：无单种归因数据")


def retry_state(lines, now):
    sites = {}
    for line in lines:
        match = re.fullmatch(r"Backlog ([\w-]+) remaining=(\d+) deferred=(\d+) reason=([\w-]*) until=(\d+)",line.strip())
        if match:
            site, left, later, reason, until = match.groups()
            sites[site] = dict(remaining=int(left), deferred=int(later), reason=reason, until=int(until))
    due = min((item["until"] for item in sites.values()),default=0)
    return dict(backlog=sites, retry_at=max(now+1800,due) if due else 0)


def plan(state, now, initial):
    if initial:
        return "wait"
    # An unconfirmed write is a separate state from the normal daily review.
    # Keep it in the review lane until the pending inventory has been checked
    # and the protected recovery worker has finished.  This prevents a failed
    # apply from becoming stuck until the next day or being replayed blindly.
    if state.get("apply_review_pending"):
        return "review" if state.get("review_due", 0) <= now.timestamp() else "wait"
    if now.hour*60+now.minute < 260 or state.get("attempt")==str(now.date()):
        if 0 < state.get("retry_at",0) <= now.timestamp():
            return "cache"
        return "review"
    sunday = now.date()-dt.timedelta(days=(now.weekday()+1)%7)
    if state.get("full","") < str(sunday):
        return "full"
    return "delta"


def due_sites(state, now):
    return sorted(k for k,v in state.get("backlog",{}).items()
                  if v["until"] <= now and k not in state.get("holds",[]))


def mismatch_review_due(state, now):
    """Return true when the protected mismatch lane may run one more check."""
    if not state.get("mismatch_review_pending"):
        return False
    due = state.get("mismatch_review_due")
    if type(due) is not int or due <= 0:
        started = state.get("recovery_started_at", 0)
        due = started + REVIEW_INTERVAL if type(started) is int and started > 0 else 0
    return due > 0 and now >= due


def finish_apply(state, lines, result, selected, started, now):
    holds=set(state.get("holds",[]))
    for line in lines:
        match=HOLD.search(line)
        if match:
            holds.add(match[1] or match[2])
    state["holds"]=sorted(holds)
    if result or not any(line.strip()=="QueueComplete" for line in lines):
        # Never replay a write. An exhausted read timeout after confirmed
        # pause must pass a fresh inventory check at the next cycle.
        blocked=[line for line in lines if line.startswith("BatchHold ")]
        inventory=any(line.strip()=="InventoryUnavailable" for line in lines)
        observation=(bool(blocked) and all("stage=observe " in line for line in blocked)
                     and any(line.startswith("Error: xseed verification is unknown; keep it paused:")
                             and ("deadline exceeded" in line or "timeout" in line.lower()) for line in lines)
                     and not any("pause is unconfirmed" in line for line in lines))
        if observation:
            state["review_due"]=now+REVIEW_INTERVAL
            state["verify_pause"]=True
        elif not blocked and not inventory:
            # The command outcome is unknown.  Do not schedule the same write
            # again.  A later cycle must inspect qB and let the protected
            # recovery worker settle any pending task first.
            state["apply_review_pending"] = True
            state.pop("mismatch_review_pending", None)
            state["review_due"] = now + REVIEW_INTERVAL
        state["retry_at"]=now+REVIEW_INTERVAL if observation or (inventory and not blocked) else 0
        return False
    if any(line.startswith("Isolated ") for line in lines):
        state["review_due"]=now+600
    previous=state.get("backlog",{})
    waiting={k:v for k,v in previous.items() if selected and k not in selected and k not in holds}
    latest=retry_state(lines,now)["backlog"]
    for k,v in latest.items():
        if k not in holds:
            v["until"]=max(started+1800,v["until"])
            waiting[k]=v
    # Unsubmitted full checks and pre-submit failures were not added to qB.
    for line in lines:
        deferred=re.match(r"^(FullDeferred|ApplyFailed) ([\w-]+)\b",line)
        if deferred and deferred[2] not in holds:
            entry=waiting.setdefault(deferred[2],dict(remaining=0,deferred=0,reason="retry",until=now+1800))
            entry["remaining"]+=1
            entry["until"]=min(entry["until"],now+1800)
    state["backlog"]=waiting
    state["retry_at"]=min((v["until"] for v in waiting.values()),default=0)
    return True


def cycle(db, preview=False):
    now = dt.datetime.now()
    today = str(now.date())
    initial = (live("ptool-iyuu-full.service") or live("ptool-iyuu-resume.service") or live("ptool-iyuu-optimized.service") or (live("ptool-iyuu-split.service") or live("ptool-iyuu-pieces.service")))
    state = load("schedule.json")
    # Older scheduler versions recorded an unconfirmed apply only in the
    # human-readable result.  Promote that durable evidence once, so the
    # bounded review state machine also handles an upgrade in place.
    if (not preview and "执行未确认" in str(state.get("result", "")) and
            not state.get("apply_review_pending")):
        state["apply_review_pending"] = True
        state["review_due"] = int(time.time())
        state["retry_at"] = 0
        write("schedule.json", json.dumps(state, ensure_ascii=False))
    action = plan(state, now, initial)
    print("plan",action,flush=True)
    if preview or action=="wait":
        return
    review_due=0<state.get("review_due",0)<=time.time()
    # A same-day ordinary review marker must not suppress the independent
    # mismatch clock.  The latter can become due after the daily review has
    # already completed.
    mismatch_due_now = mismatch_review_due(state, int(time.time()))
    if action=="review" and state.get("review")==today and not review_due and not mismatch_due_now:
        return
    try:
        items = rows()
        if not items and db.execute("SELECT 1 FROM seen LIMIT 1").fetchone():
            raise RuntimeError("unexpected empty client inventory")
    except Exception:
        state["result"]=today+" 客户端未响应，保留积压"
        if action!="review":
            state["retry_at"]=int(time.time())+600
        write("schedule.json",json.dumps(state,ensure_ascii=False))
        raise
    report = {"pending":sum("_xseed_pending" in split_tags(t["tags"]) for t in items)}
    if any(t["downloaded"]>0 or t["state"] in ("error","missingFiles","downloading","forcedDL") for t in items):
        raise RuntimeError("unexpected payload or file error")
    def save(label):
        state["result"]=today+" "+label
        write("schedule.json",json.dumps(state,ensure_ascii=False))
    if state.get("verify_pause"):
        pending=[t for t in items if "_xseed_pending" in split_tags(t["tags"])]
        if not pending or any(t["state"] not in ("stoppedUP","stoppedDL") for t in pending):
            state["retry_at"]=int(time.time())+600
            save("等待确认客户端暂停状态")
            return
        state.pop("verify_pause")
    if state.get("apply_review_pending"):
        # Never let the scheduler start a new write while a previous outcome
        # is unresolved.  The recovery unit is the only permitted writer in
        # this phase and gets a fresh inventory on every review interval.
        if report["pending"]:
            if not live("ptool-iyuu-recover.service"):
                outcome = recovery_outcome(state)
                if outcome == "confirmed_mismatch_only":
                    state.pop("apply_review_pending", None)
                    state["mismatch_review_pending"] = True
                    state["mismatch_review_due"] = int(time.time()) + REVIEW_INTERVAL
                    state["review"] = today
                    save("未知写入已确认是 mismatch，保留保护并开放无关站点")
                    return
                start_recovery(state)
            state["review_due"] = int(time.time()) + REVIEW_INTERVAL
            state["review"] = today
            save("上轮未确认，已安排保护复核")
            return
        state.pop("apply_review_pending")
        state.pop("mismatch_review_pending", None)
        state.pop("review_due", None)
        state["retry_at"] = int(time.time()) + REVIEW_INTERVAL
        state["review"] = today
        save("上轮未确认已复核，安排缓存重试")
        return
    # Confirmed mismatches remain paused and protected, but they still get a
    # bounded natural recheck.  Keep this lane independent from the daily
    # discovery review so unrelated safe cache work is not blocked and a
    # same-day review marker cannot suppress every later mismatch check.
    now_epoch = int(time.time())
    if mismatch_review_due(state, now_epoch):
        if live("ptool-iyuu-recover.service"):
            state["mismatch_review_due"] = now_epoch + REVIEW_INTERVAL
            save("mismatch保护复核进行中")
            return
        start_recovery(state)
        state["mismatch_review_due"] = int(time.time()) + REVIEW_INTERVAL
        state["review"] = today
        save("mismatch保护复核已安排")
        return
    def run(args, suffix):
        with (DIR/(today+"-"+suffix+".log")).open("a") as f:
            return subprocess.run(args,stdout=f,stderr=subprocess.STDOUT).returncode
    if state.get("review")!=today or review_due:
        if report["pending"] and not live("ptool-iyuu-recover.service"):
            if any(t["state"].startswith("checking") for t in items):
                state["review_due"]=int(time.time())+600
            else:
                start_recovery(state)
                state.pop("review_due",None)
        elif not report["pending"]:
            state.pop("review_due",None)
            state.pop("mismatch_review_pending",None)
        state["review"]=today
        save("复核任务已检查")
    if action=="review":
        return
    if INITIAL.exists() and not state.get("initial_reviewed"):
        holds=set(state.get("holds",[]))
        for line in INITIAL.read_text(errors="replace").splitlines():
            m=HOLD.search(line)
            if m:
                holds.add(m[1] or m[2])
        state.update(holds=sorted(holds),initial_reviewed=True)
    for log in ("resume.log", "optimized.log", "split.log", "pieces.log"):
        path = DIR / log
        if path.exists() and not state.get(log):
            holds = set(state.get("holds", []))
            with path.open(errors="replace") as f:
                for line in f:
                    match = HOLD.search(line)
                    if match:
                        holds.add(match[1] or match[2])
            state.update(holds=sorted(holds))
            state[log] = True
    rc = 0
    state["retry_at"] = int(time.time()) + 1800
    if action != "cache":
        state["attempt"]=today
        save("扫描 "+action)
        rc=run(SCAN+["--scan",action,"--request-server","yes","--dry-run"],"scan")
    if not rc and action=="full":
        state["full"]=today
    # Failed remote discovery must not hide local retry opportunities.
    hashes=[h for h, in db.execute("SELECT hash FROM seen")]
    write("managed.txt","".join(h+"\n" for h in hashes))
    started=int(time.time())
    # Respect the shared Audiences budget before starting another client inventory.
    if action=="cache" and state.get("backlog"):
        aud=state["backlog"].get("audiences")
        rate=ROOT/"audiences-rate.json"
        if aud and rate.exists():
            until=int(json.loads(rate.read_text()).get("until",0))
            if until>started:
                aud.update(until=max(until,aud["until"]),reason="site-cooldown")
        selected=due_sites(state,started)
        if not selected:
            state["retry_at"]=min((v["until"] for k,v in state["backlog"].items() if k not in state.get("holds",[])),default=0)
            save("等待站点冷却")
            return
    else:
        selected=[]
    args=SCAN+["--parallel-sites","--site-batch","120","--request-server","no","--skip-targets-file",str(DIR/"managed.txt")]
    if selected:
        args+=["--include-sites",",".join(selected)]
    elif state.get("holds"):
        args+=["--exclude-sites",",".join(state["holds"])]
    save("缓存重试" if rc or action=="cache" else "执行 "+action)
    logpath = DIR/(today+"-apply.log")
    offset = logpath.stat().st_size if logpath.exists() else 0
    result=run(args,"apply")
    with logpath.open(errors="replace") as f:
        f.seek(offset)
        current = f.readlines()
    if not finish_apply(state,current,result,selected,started,int(time.time())):
        save("客户端读取失败，保留积压待重试" if state["retry_at"] else "执行未确认，保留积压待复核")
        raise RuntimeError("incomplete apply")
    save("执行结束，需复核日志" if rc or result else "执行结束")
    if rc or result:
        raise RuntimeError("partial batch")


def main():
    os.umask(0o077)
    DIR.mkdir(mode=0o700,exist_ok=True)
    op=sys.argv[1] if len(sys.argv)>1 else "status"
    db=store()
    if op=="status":
        show(db)
    elif op=="sample":
        items = rows(track=True)
        if not items and db.execute("SELECT 1 FROM seen LIMIT 1").fetchone():
            raise RuntimeError("unexpected empty sample")
        report=summarize(items,dt.datetime.now(),db)
        if report["alerts"]:
            print("IYUU alerts:",report["alerts"],flush=True)
            sys.exit(1)
    elif op in ("cycle","plan"):
        with (DIR/"cycle.lock").open("a") as lock:
            try:
                fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:
                return
            cycle(db,op=="plan")
    else:
        sys.exit(2)


if __name__=="__main__":
    try:
        main()
    except Exception as exc:
        print("IYUU failed:",type(exc).__name__,file=sys.stderr)
        sys.exit(1)
