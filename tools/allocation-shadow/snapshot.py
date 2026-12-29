"""Collect a read-only resource baseline for the production local qBittorrent client."""

import argparse
import contextlib
import datetime
import fcntl
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import parse_qs, unquote, urljoin, urlsplit, urlunsplit

try:
    import tomllib
except ImportError:
    import tomli as tomllib

try:
    from resource_lease import LeaseStore
except ImportError:  # pragma: no cover - direct production path has this module beside snapshot.py
    LeaseStore = None


def pool():
    return dict(tasks=0, logical_bytes=0, remaining_bytes=0, seeding=0,
                seeding_bytes=0, uploading_bytes_per_second=0, errors=0)


def add(bucket, torrent):
    size, left = torrent["size"], torrent["amount_left"]
    if type(size) is not int or type(left) is not int or not 0 <= left <= size:
        raise ValueError("invalid client size")
    bucket["tasks"] += 1
    bucket["logical_bytes"] += size
    bucket["remaining_bytes"] += left
    bucket["uploading_bytes_per_second"] += torrent["upspeed"]
    if torrent["state"] in {"uploading", "stalledUP", "forcedUP"} and left == 0:
        bucket["seeding"] += 1
        bucket["seeding_bytes"] += size
    if torrent["state"] in {"missingFiles", "error", "unknown"}:
        bucket["errors"] += 1


def is_iyuu_task(category, tags):
    """Recognize current and legacy IYUU markers without trusting category alone."""
    if category != "_iyuu":
        return False
    return ("_xseed" in tags or "_xseed_pending" in tags or
            any(tag.startswith("_xseed_source_pending:") for tag in tags))


def summarize(sync, sites, reserve):
    if sync.get("full_update") is not True or reserve < 0:
        raise ValueError("incomplete client snapshot")
    groups = {name: {} for name in sites}
    groups["unassigned"] = {}
    total = pool()
    for torrent in sync["torrents"].values():
        tags = {s.strip() for s in torrent["tags"].split(",")}
        names = [tag[5:] for tag in tags if tag.startswith("site:")]
        owner = names[0] if len(names) == 1 and names[0] in sites else "unassigned"
        category = torrent["category"]
        tags = {s.strip() for s in torrent["tags"].split(",")}
        if category.startswith("dynamic-seeding-") or "_dynamic_official" in tags:
            kind = "dynamic_official"
        elif owner != "unassigned" and (category == "official-seeding-" + owner or
                                        (owner == "hh" and category == "官保") or
                                        "_official_point" in tags):
            kind = "official"
        elif is_iyuu_task(category, tags):
            kind = "iyuu"
        elif category == "_brush":
            kind = "ordinary_brush"
        elif category.startswith("assessment-"):
            kind = "assessment"
        elif category == "qingwa-progress":
            kind = "qingwa_progress"
        else:
            kind = "other"
        if kind not in groups[owner]:
            groups[owner][kind] = pool()
        add(groups[owner][kind], torrent)
        add(total, torrent)
    free = sync["server_state"]["free_space_on_disk"]
    if type(free) is not int or free < 0:
        raise ValueError("unknown free space")
    return dict(pools=groups, total=total, free_bytes=free, reserve_bytes=reserve,
                headroom_before_unseen_commitments_bytes=max(0, free - total["remaining_bytes"] - reserve))


def load_inventory_cache(path, now=None, max_age=900):
    """Load a complete qB snapshot and fail closed when it is stale."""
    path = Path(path)
    document = json.loads(path.read_text())
    if document.get("schema_version") != 1 or document.get("full_update") is not True:
        raise ValueError("incomplete qB inventory cache")
    observed = document.get("observed_at")
    if type(observed) is not int or observed < 0:
        raise ValueError("invalid qB inventory cache timestamp")
    now = int(time.time()) if now is None else now
    if type(now) is not int or now < observed or now - observed > max_age:
        raise ValueError("stale qB inventory cache")
    server_state = document.get("server_state")
    free = server_state.get("free_space_on_disk") if isinstance(server_state, dict) else None
    if type(free) is not int or free < 0:
        raise ValueError("qB inventory cache has unknown free space")
    torrents = document.get("torrents")
    if not isinstance(torrents, dict):
        raise ValueError("invalid qB inventory cache torrents")
    return document


def read_qingwa(now):
    # Use a recent existing worker observation. Sampling must not consume a site request or a lock.
    result = subprocess.run(["journalctl", "-u", "qingwa-retention.service",
                             "--since", "30 minutes ago", "-r", "-n", "200",
                             "--no-pager", "-o", "cat"], capture_output=True, text=True, timeout=15)
    if result.returncode:
        return None
    for line in result.stdout.splitlines():
        try:
            report = json.loads(line)
            account, plan = report["account"], report["plan"]
            stamp = account["ObservedAt"]
            if not 0 <= now - stamp <= 1800:
                continue
            return dict(observed_at=stamp, account=account["AccountFingerprint"],
                        counted_download_lower=account["DownloadedLower"],
                        counted_download_upper=account["DownloadedUpper"],
                        uploaded_lower=account["UploadedLower"], uploaded_upper=account["UploadedUpper"],
                        points=account["SeedingPoints"], points_per_hour=account["PointsPerHour"],
                        points_gap=plan["points_remaining"],
                        charged_download_gap_bytes=plan["counted_download_remaining_bytes"],
                        age_wait_days=plan["age_wait_days"], no_add=report["client_no_add"],
                        downloading_slots=report["site_download_slots_used"],
                        download_budget_bytes=plan["download_budget_bytes"], mode=plan["mode"],
                        # Qingwa's retention worker is not evidence of a
                        # newcomer assessment.  The old planner conflated
                        # the two and permanently raised Qingwa to stage 1.
                        assessment_active=bool(plan.get("assessment_active", False)),
                        retained=bool(plan.get("retention", {}).get("retained", False)))
        except (KeyError, TypeError, ValueError):
            continue
    return None


def hh_fields(doc):
    labels = {"做种积分：": "points", "加入日期：": "joined", "上传量：": "uploaded",
              "下载量：": "counted_download", "实际下载量：": "actual_download"}
    fields = {}
    for label in doc.select("span.font-bold"):
        key = labels.get(label.get_text(strip=True))
        if key is None:
            continue
        value = label.find_next_sibling("span")
        if key in fields or value is None:
            raise ValueError("ambiguous HH account field")
        fields[key] = value.get_text(" ", strip=True)
    if fields.keys() != set(labels.values()):
        raise ValueError("incomplete HH account fields")
    for key in ("uploaded", "counted_download", "actual_download"):
        size = re.fullmatch(r"([\d,.]+)\s*([KMGTPE]?)(?:i?B)", fields[key])
        if not size:
            raise ValueError("unknown HH traffic units")
        fields[key + "_bytes"] = round(float(size[1].replace(",", "")) * 1024 ** " KMGTPE".index(size[2] or " "))
        del fields[key]
    fields["joined"] = datetime.date.fromisoformat(fields["joined"][:10]).isoformat()
    fields["points"] = float(fields["points"].replace(",", ""))
    return fields


def read_hh(site, folder, now):
    import requests
    from bs4 import BeautifulSoup

    # Reuse a timestamped account reading for six hours. Pool observations stay hourly.
    base = site["url"].rstrip("/") + "/"
    origin = urlsplit(base)
    if origin.scheme != "https" or origin.username:
        raise ValueError("invalid HH origin")
    # Keep the cache scoped to the configured account session without storing its credentials.
    scope = hashlib.sha256((base + "\n" + site["cookie"]).encode()).hexdigest()
    for p in sorted(folder.glob("????????T??????Z.json"), reverse=True)[:7]:
        cached = json.loads(p.read_text()).get("hh_account")
        if cached and cached.get("scope") == scope and 0 <= now - cached["observed_at"] < 6 * 3600:
            return cached
    with requests.Session() as session:
        session.headers.update({"Cookie": site["cookie"], "User-Agent": site.get("userAgent") or "Mozilla/5.0"})

        def page(target):
            if (urlsplit(target).scheme, urlsplit(target).netloc) != (origin.scheme, origin.netloc):
                raise ValueError("unexpected HH profile origin")
            res = session.get(target, allow_redirects=False, timeout=(5, 12))
            if res.status_code != 200:
                raise ValueError("HH account page unavailable")
            return BeautifulSoup(res.content, "html.parser")

        def own_profile(doc):
            links = set()
            for a in doc.select('#user-info-panel a[href*="userdetails.php"]'):
                link = urljoin(base, a["href"])
                parsed = urlsplit(link)
                query = parse_qs(parsed.query)
                if parsed.path == "/userdetails.php" and set(query) == {"id"} and len(query["id"]) == 1 and query["id"][0].isdigit():
                    links.add(link)
            if len(links) != 1:
                raise ValueError("ambiguous HH user profile")
            return links.pop()

        url = own_profile(page(urljoin(base, "index.php")))
        doc = page(url)
        if own_profile(doc) != url:
            raise ValueError("HH profile identity changed")
        return dict(observed_at=now, scope=scope, **hh_fields(doc))


def load_account_states(folder):
    result = {}
    path = Path(folder)
    if not path.exists():
        return result
    for item in path.glob("*.json"):
        try:
            value = json.loads(item.read_text())
            if value.get("site"):
                result[value["site"]] = value
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            continue
    return result


def account_priority(account, rule):
    """Prioritize a verified account by its next upgrade/retention gap.

    A fixed time gate already reached while measurable conditions remain is
    more urgent than an account that has not reached its time gate.
    """
    if not account:
        return None
    rule = rule or {}
    gaps = []
    for key, current, target in (("weeks", account.get("weeks"), account.get("next_weeks", rule.get("next_weeks"))),
                                 ("download", account.get("download_bytes"), account.get("next_download_bytes", rule.get("next_download_bytes"))),
                                 ("ratio", account.get("ratio"), account.get("next_ratio", rule.get("next_ratio"))),
                                 ("points", account.get("points"), account.get("next_points", rule.get("next_points")))):
        if isinstance(current, (int, float)) and isinstance(target, (int, float)):
            gaps.append((key, current < target))
    if not gaps:
        return None
    time_reached = not next((missing for key, missing in gaps if key == "weeks"), True)
    if time_reached and any(missing for key, missing in gaps if key != "weeks"):
        return 3
    if any(missing for _, missing in gaps):
        return 4
    return 5


def load_rule_snapshots(rule_folder, now):
    """Load normalized authenticated site rules for the global planner.

    Stale or malformed files are retained as diagnostics but are never marked
    usable, so an old FAQ cannot silently raise a site's allocation priority.
    """
    result = {}
    folder = Path(rule_folder)
    if not folder.exists():
        return result
    for path in sorted(folder.glob("*.json")):
        try:
            item = json.loads(path.read_text())
            observed = item.get("ObservedAt")
            if observed:
                # Go may emit nanosecond precision, while Python accepts at
                # most six fractional digits in fromisoformat.
                normalized = re.sub(r"(\.\d{6})\d+([+-]\d\d:\d\d)$", r"\1\2", observed)
                age = now - datetime.datetime.fromisoformat(normalized).timestamp()
            else:
                age = None
            item["fresh"] = isinstance(age, (int, float)) and 0 <= age <= 7 * 86400
            item["age_seconds"] = age
            result[path.stem] = item
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            result[path.stem] = {"fresh": False, "error": "invalid_rule_snapshot"}
    return result


@contextlib.contextmanager
def client_lock(config_path, timeout=60):
    """Serialize a full qBittorrent observation with client mutations.

    qBittorrent 5 can spend several seconds producing a full sync response for
    a large task set.  Starting another login or inventory request concurrently
    makes both requests less reliable, so the shadow observer uses the same
    lock as the mutating executors while it reads the client.
    """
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
                time.sleep(0.2)
        try:
            yield handle
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def snapshot(config_path, folder, inventory_cache=None, inventory_cache_max_age=900,
             lease_db=None):
    config = tomllib.loads(config_path.read_text())
    clients = [c for c in config["clients"] if c.get("name") == "local"]
    if len(clients) != 1 or clients[0].get("type") != "qbittorrent":
        raise ValueError("expected one local qBittorrent")
    client = clients[0]
    reserve = re.fullmatch(r"(\d+)GiB", client["brushMinDiskSpace"])
    if not reserve:
        raise ValueError("unsupported disk reserve")
    u = urlsplit(client["url"])
    if u.scheme not in {"https", "http"} or not u.hostname:
        raise ValueError("invalid client URL")
    base = urlunsplit((u.scheme, u.netloc.rsplit("@", 1)[-1], u.path.rstrip("/") + "/", "", ""))
    site_names = {s.get("name") or s["type"] for s in config["sites"]}
    reserve_bytes = int(reserve[1]) * 2**30
    if inventory_cache is not None:
        cached = load_inventory_cache(inventory_cache, max_age=inventory_cache_max_age)
        data = summarize(cached, site_names, reserve_bytes)
        data["inventory_source"] = dict(kind="shared_cache",
                                         observed_at=cached["observed_at"],
                                         rid=cached.get("rid"),
                                         age_seconds=int(time.time()) - cached["observed_at"])
    else:
        import requests
        with client_lock(config_path):
            with requests.Session() as session:
                session.trust_env = False
                session.headers["Referer"] = base
                response = session.post(base + "api/v2/auth/login", timeout=10, allow_redirects=False,
                                        data={"username": client.get("username", unquote(u.username or "")),
                                              "password": client.get("password", unquote(u.password or ""))})
                if response.status_code != 200 or response.text.strip() != "Ok.":
                    raise ValueError("client authentication failed")
                response = session.get(base + "api/v2/sync/maindata", params={"rid": 0},
                                       timeout=35, allow_redirects=False)
                response.raise_for_status()
                data = summarize(response.json(), site_names, reserve_bytes)
        data["inventory_source"] = dict(kind="direct_qb_sync")
    data["active_client"] = {"name": client["name"], "type": client["type"]}
    data["other_clients"] = {}
    data["headroom_after_visible_clients_before_unseen_bytes"] = data["headroom_before_unseen_commitments_bytes"]
    if lease_db is not None:
        if LeaseStore is None:
            raise ValueError("resource lease module unavailable")
        with LeaseStore(lease_db) as leases:
            data["resource_leases"] = leases.active_summary()
    else:
        data["resource_leases"] = {"observed_at": int(time.time()),
                                    "total_bytes": 0, "total_count": 0,
                                    "by_volume": {}}
    data["headroom_after_visible_clients_before_unseen_bytes"] = max(
        0, data["headroom_before_unseen_commitments_bytes"] -
        data["resource_leases"]["total_bytes"])
    now = int(time.time())
    data.update(observed_at=now, qingwa=read_qingwa(now),
                rule_snapshots=load_rule_snapshots("/var/lib/ptool/rules", now))
    data["assessment_sites"] = [s.get("name") or s.get("type")
                                for s in config["sites"] if not s.get("disabled") and (s.get("assessmentOnly") or s.get("assessmentEnabled"))]
    # The service logs the personal target only after official targets are met.
    data["commitments"] = {}
    # Long-term floor is concurrent with the exam. Never demote an active
    # newcomer to the personal-commitment stage merely for having a floor.
    if "audiences" in data["assessment_sites"]:
        data["official_retention_goals"] = {"audiences": {"floor_bytes": 2 << 40, "target_bytes": 2151 << 30}}
    if "ubits" in data["assessment_sites"]:
        try:
            log = subprocess.check_output(["journalctl", "-u", "ubits-assessment.service",
                "--since", "2 hours ago", "-n", "120", "-o", "cat"], timeout=5, text=True)
            for line in reversed(log.splitlines()):
                if line.startswith("Site assessment bonus:"):
                    break
                match = re.match(r"Personal commitment: ([0-9.]+)/([0-9]+), required ([0-9.]+)/h; official assessment complete=true", line)
                if match:
                    points, goal, rate = map(float, match.groups())
                    if points < goal:
                        data["commitments"]["ubits"] = dict(points=points, target=goal, required_per_hour=rate)
                    break
        except (OSError, ValueError, subprocess.SubprocessError):
            pass
    data["account_states"] = load_account_states("/var/lib/ptool/accounts")
    names = [s.get("name") or s.get("type") for s in config["sites"]]
    data["rule_audit"] = {name: {"verified": bool(data["rule_snapshots"].get(name, {}).get("fresh")),
                                  "source": data["rule_snapshots"].get(name, {}).get("Source"),
                                  "reason": "fresh_rule_snapshot" if data["rule_snapshots"].get(name, {}).get("fresh") else "missing_fresh_rule_snapshot"}
                           for name in names}
    hh = next((s for s in config["sites"] if (s.get("name") or s["type"]) == "hh"), None)
    data["hh_account"] = None
    if hh:
        try:
            data["hh_account"] = read_hh(hh, folder, now)
        except (KeyError, ValueError, OSError, ImportError):
            pass  # A missing account observation cannot invalidate the client inventory.
    return data


def write_snapshot(folder, data):
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    stamp = datetime.datetime.fromtimestamp(data["observed_at"], datetime.timezone.utc)
    dest = folder / stamp.strftime("%Y%m%dT%H%M%SZ.json")
    with tempfile.NamedTemporaryFile(mode="w", dir=folder, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(data, stream, ensure_ascii=False, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
            os.link(temporary, dest)
        finally:
            temporary.unlink()
    return dest


def rolling_progress(folder, current):
    """Compare settled account counters with a prior observation within the last week."""
    latest = current.get("qingwa")
    if not latest or not folder.exists():
        return None
    for path in sorted(folder.glob("????????T??????Z.json"), reverse=True)[:180][::-1]:
        old = json.loads(path.read_text()).get("qingwa")
        if not old or old["account"] != latest["account"]:
            continue
        elapsed = latest["observed_at"] - old["observed_at"]
        if not 3600 <= elapsed <= 7 * 86400:
            continue
        if (latest["counted_download_upper"] < old["counted_download_lower"]
                or latest["points"] < old["points"]):
            continue
        charged = max(0, latest["counted_download_lower"] - old["counted_download_upper"])
        points = latest["points"] - old["points"]
        days = elapsed / 86400
        return dict(window_hours=days * 24, charged_gib_per_day_lower=charged / 2**30 / days,
                    observed_points_per_hour=points / (days * 24),
                    charged_gap_days=latest["charged_download_gap_bytes"] / (charged / days) if charged else None,
                    points_gap_days=latest["points_gap"] / (points / days) if points else None)
    return None


def shadow_plan(current):
    """Queue review work, while executing no borrowing, admission or removals."""
    pools = current["pools"]
    reclaim_candidates = {}
    for name, kinds in pools.items():
        ordinary = kinds.get("ordinary_brush", {})
        # The inventory already excludes incomplete/error tasks from the
        # seeding byte counters. Keep this report advisory until a site policy
        # explicitly enables a destructive executor.
        reclaim_candidates[name] = dict(tasks=ordinary.get("tasks", 0),
                                        logical_bytes=ordinary.get("logical_bytes", 0),
                                        seeding_bytes=ordinary.get("seeding_bytes", 0),
                                        protected_kinds={k: v.get("tasks", 0)
                                                         for k, v in kinds.items()
                                                         if k != "ordinary_brush"})
    hh = pools.get("hh", {})
    mteam = pools.get("mteam", {}).get("ordinary_brush", {})
    donors = []
    if hh.get("ordinary_brush", {}).get("logical_bytes", 0):
        donors.append(dict(site="hh", source="ordinary_brush", policy="official_only",
                           review_pool_bytes=hh["ordinary_brush"]["logical_bytes"],
                           official_seeding_bytes=hh.get("official", {}).get("seeding_bytes", 0)))
    if mteam.get("seeding_bytes", 0) > 2**40:
        donors.append(dict(site="mteam", source="ordinary_brush", policy="verify_rank_and_seed_floor",
                           review_pool_bytes=mteam["seeding_bytes"] - 2**40))
    q = current["qingwa"]
    if q is None:
        action = "await_fresh_account"
    elif q["no_add"] or q["mode"] in {"hold", "wait-rank"}:
        action = "hold"
    elif q["age_wait_days"] == 0 and q["mode"] == "counted-download" and q["download_budget_bytes"] > 0:
        action = "await_download_slot" if q["downloading_slots"] >= 2 else "review_counted_candidate"
    else:
        action = "follow_site_plan"
    maintenance = None
    a = current.get("hh_account")
    if a:
        date = datetime.datetime.fromtimestamp(a["observed_at"], datetime.timezone(datetime.timedelta(hours=8))).date()
        maturity = datetime.date.fromisoformat(a["joined"]) + datetime.timedelta(weeks=80)
        days = max(0, (maturity - date).days)
        charged_gap = max(0, (1536 * 2**30) - a["counted_download_bytes"])
        points_gap = max(0, 1300000 - a["points"])
        maintenance = dict(days_to_80_weeks=days, counted_gap_bytes=charged_gap,
                           points_to_threshold=points_gap, points_must_exceed_threshold=True,
                           counted_gib_per_day_to_maturity=charged_gap / (2**30 * days) if days else None,
                           points_per_hour_to_maturity=points_gap / (24 * days) if days else None)
    # Lower numeric stage wins. Assessment snapshots are newcomer stage 0,
    # while sites without a fresh normalized rule remain maintenance-only until
    # their own authoritative lifecycle worker reports a stronger obligation.
    priorities = {}
    for name in current["pools"]:
        rule = current.get("rule_snapshots", {}).get(name)
        if rule and rule.get("fresh"):
            stage = int(rule.get("RetentionStage", 5))
            # A normalized FAQ rank is an upgrade target, not proof of an
            # active newcomer assessment.  Treat legacy zero-valued snapshots
            # as maintenance until an assessment worker reports account state.
            if stage == 0 and not rule.get("AssessmentActive"):
                stage = 5
            priorities[name] = stage
        else:
            priorities[name] = 5
    # Configured newcomer assessment is authoritative.
    for name in current.get("assessment_sites", []):
        priorities[name] = 1 if name in current.get("commitments", {}) else 0
    for name, account in current.get("account_states", {}).items():
        candidate = account_priority(account, current.get("rule_snapshots", {}).get(name))
        if candidate is not None and name in priorities:
            priorities[name] = min(priorities[name], candidate)
    stale_sites = {}
    now_value = current.get("observed_at", time.time())
    for name, account in current.get("account_states", {}).items():
        stamp = account.get("data_updated_at") or account.get("observed_at")
        try:
            if isinstance(stamp, str):
                stamp = datetime.datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()
            age = now_value - float(stamp)
            if age > 7 * 86400:
                stale_sites[name] = {"age_seconds": age, "threshold_seconds": 7 * 86400, "reason": "account_data_stale"}
                if name in priorities:
                    priorities[name] = 99
        except (TypeError, ValueError, OverflowError):
            stale_sites[name] = {"reason": "account_data_timestamp_invalid"}
            if name in priorities:
                priorities[name] = 99
    if ("qingwa" in priorities and q is not None and
            q.get("assessment_active") and not q.get("no_add")):
        priorities["qingwa"] = 1
    if "hh" in priorities and current.get("hh_account"):
        priorities["hh"] = min(priorities["hh"], 2)
    # Actual destructive executors are explicitly allow-listed.  A site can
    # appear in the donor review queue without being eligible for deletion.
    executor_policy = {}
    for name in current["pools"]:
        if name in stale_sites:
            executor_policy[name] = {"enabled": False, "reason": "account_data_stale"}
        else:
            executor_policy[name] = {"enabled": name == "mteam",
                                     "reason": "mteam_release_timer" if name == "mteam" else
                                               "site_rule_audit_required"}
    return dict(mode="shadow", donor_review_order=donors, reclaim_candidates=reclaim_candidates,
                qingwa_next=action,
                hh_maintenance=maintenance, lifecycle_priority=priorities,
                executor_policy=executor_policy,
                stale_sites=stale_sites,
                paused_sites=sorted(stale_sites),
                verified_transfer_bytes=0)


# The global allocator is deliberately a report-only layer.  Its ranks express
# the ordering agreed by the lifecycle policy, while each concrete executor
# still has to re-read its own site, task and shared-content evidence.
RELEASE_RANK = {
    "ordinary_brush": 10,
    "iyuu": 20,
    "other": 30,
    "official": 40,
    "dynamic_official": 50,
    "assessment": 60,
    "qingwa_progress": 60,
}
PROTECTED_KINDS = {"assessment", "qingwa_progress"}


def global_allocation_plan(current, site_floor_count=1, pressure_headroom_bytes=5 * 2**30):
    """Build a conservative cross-module allocation plan without mutations.

    A site floor is enforced on the total site task count.  The report keeps
    dynamic official seeding above ordinary official seeding in the release
    order and refuses to turn logical bytes into physical savings without a
    later per-asset reference check.
    """
    if type(site_floor_count) is not int or site_floor_count < 0:
        raise ValueError("invalid site floor")
    if type(pressure_headroom_bytes) is not int or pressure_headroom_bytes < 0:
        raise ValueError("invalid pressure headroom")
    free = current.get("free_bytes")
    reserve = current.get("reserve_bytes")
    total = current.get("total") or {}
    remaining = total.get("remaining_bytes")
    if any(type(value) is not int or value < 0 for value in (free, reserve, remaining)):
        raise ValueError("incomplete allocation accounting")
    leases = current.get("resource_leases") or {}
    lease_reserved = leases.get("total_bytes", 0)
    if type(lease_reserved) is not int or lease_reserved < 0:
        raise ValueError("invalid resource lease accounting")
    headroom = free - reserve - remaining - lease_reserved
    pressure = max(0, pressure_headroom_bytes - headroom)
    if pressure:
        mode = "pressure_review"
    elif headroom < 4 * pressure_headroom_bytes:
        mode = "tight_capacity"
    else:
        mode = "capacity_available"
    # A healthy disk does not authorize cleanup.  An explicit new-site or
    # download demand appears as remaining bytes and moves the plan into the
    # pressure lane before any executor can receive candidates.
    release_allowed = mode == "pressure_review"

    priorities = (current.get("allocation") or {}).get("lifecycle_priority", {})
    policies = (current.get("allocation") or {}).get("executor_policy", {})
    pools = current.get("pools") or {}
    reclaim = []
    sites = {}
    for name, kinds in sorted(pools.items()):
        priority = priorities.get(name, 5)
        try:
            priority = int(priority)
        except (TypeError, ValueError):
            priority = 99
        total_tasks = sum(max(0, int(item.get("tasks", 0))) for item in kinds.values())
        floor = min(site_floor_count, total_tasks)
        stage = "assessment" if priority == 0 else "obligation" if priority <= 2 else "maintenance"
        policy = policies.get(name)
        unverified = isinstance(policy, dict) and policy.get("enabled") is False
        release_capacity = (max(0, total_tasks - floor)
                            if release_allowed and not unverified and stage == "maintenance" else 0)
        rows = []
        # Allocate one site's release budget across all pools.  Applying the
        # floor independently to every pool could otherwise release every
        # task when a site has several pools.
        for kind, item in sorted(kinds.items(),
                                 key=lambda pair: (RELEASE_RANK.get(pair[0], 30), pair[0])):
            tasks = max(0, int(item.get("tasks", 0)))
            logical = max(0, int(item.get("logical_bytes", 0)))
            seeding = max(0, int(item.get("seeding_bytes", 0)))
            # Dynamic and ordinary official pools may be considered only when
            # the site is in maintenance.  Their relative retention weights
            # then decide which one is reviewed first under pressure.
            protected = (unverified or kind in PROTECTED_KINDS or stage != "maintenance")
            releasable_tasks = 0 if protected else min(tasks, release_capacity)
            release_capacity -= releasable_tasks
            releasable_bytes = (seeding * releasable_tasks // tasks) if tasks else 0
            row = dict(site=name, kind=kind, tasks=tasks,
                       logical_bytes=logical, seeding_bytes=seeding,
                       retention_weight=RELEASE_RANK.get(kind, 30),
                       protected=protected, releasable_tasks=releasable_tasks,
                       releasable_bytes=releasable_bytes,
                       physical_release_requires_asset_check=True,
                       release_allowed=release_allowed,
                       reason=("site_evidence_unverified" if unverified else
                               "lifecycle_obligation" if protected else
                               "capacity_available" if not release_allowed else
                               "site_floor" if tasks and releasable_tasks == 0 else
                               "low_weight_candidate"))
            rows.append(row)
            if release_allowed and releasable_tasks:
                reclaim.append(row)
        sites[name] = dict(priority=priority, stage=stage, total_tasks=total_tasks,
                           minimum_retained_tasks=floor,
                           site_empty_protected=True, kinds=rows)

    reclaim.sort(key=lambda row: (row["retention_weight"], -row["releasable_bytes"],
                                 -sites[row["site"]]["priority"], row["site"], row["kind"]))
    admission = []
    for name, item in sites.items():
        if item["priority"] <= 2:
            admission.append(dict(site=name, priority=item["priority"], stage=item["stage"],
                                  reason="lifecycle_or_upgrade_obligation",
                                  requires_site_executor_confirmation=True))
    admission.sort(key=lambda item: (item["priority"], item["site"]))
    return dict(mode="shadow", allocation_mode=mode,
                headroom_bytes=max(0, headroom), pressure_bytes=pressure,
                release_allowed=release_allowed,
                site_floor_count=site_floor_count,
                reserved_lease_bytes=lease_reserved,
                reserved_lease_count=leases.get("total_count", 0),
                physical_release_requires_asset_check=True,
                shared_content_policy="never_count_logical_release_as_physical",
                max_release_batch_bytes=8 * 2**30,
                admission_order=admission, reclaim_order=reclaim, sites=sites)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--inventory-cache", type=Path,
                        help="Use a validated shared qB inventory instead of a full API read")
    parser.add_argument("--inventory-cache-max-age", type=int, default=900)
    parser.add_argument("--lease-db", type=Path,
                        help="Include active cross-module resource leases in capacity accounting")
    args = parser.parse_args()
    try:
        if args.inventory_cache_max_age < 0:
            raise ValueError("invalid inventory cache max age")
        current = snapshot(args.config, args.output, args.inventory_cache,
                           args.inventory_cache_max_age, args.lease_db)
        current["qingwa_observed_rates"] = rolling_progress(args.output, current)
        current["allocation"] = shadow_plan(current)
        current["global_allocation"] = global_allocation_plan(current)
        output = write_snapshot(args.output, current)
        print(output.name)
    except Exception as error:
        # Network and parser exceptions may contain a tracker URL or a configuration value.
        sys.exit("Allocation observation failed (" + type(error).__name__ + ")")
