import runpy
import unittest
from pathlib import Path

adapter = runpy.run_path(str(Path(__file__).with_name("audiences-status.py")))


class AudiencesTest(unittest.TestCase):
    def test_only_complete_active_tagged_official_once(self):
        row = dict(hash="abc", category=adapter["CATEGORY"], tags=", ".join(adapter["TAGS"]),
                   state="stalledUP", progress=1, completed=100, total_size=100,
                   tracker="https://t.audiences.me/announce")
        for change in (dict(tags="nodel"), dict(category="other"), dict(state="stoppedUP"),
                       dict(completed=90), dict(progress=.5), dict(tracker="https://other.invalid")):
            self.assertEqual(adapter["report"]([{**row, **change}])["active_bytes"], 0)
        result = adapter["report"]([row, row])
        self.assertEqual(result["gap_to_2_TiB_bytes"], (2 << 40) - 100)
        self.assertEqual(result["official_pool_target_bytes"], 2 << 40)
        self.assertIsNone(result["site_verified"])
        self.assertEqual(result["site_verification"], "delegated_to_ptool_assessment")
        self.assertEqual(result["official_pool"]["counted_tasks"], 1)
        self.assertEqual(result["official_pool"]["uncounted_reasons"]["duplicate_hash"]["tasks"], 1)

    def test_official_pool_exposes_uncounted_reasons_without_counting_bytes(self):
        row = dict(hash="abc", category=adapter["CATEGORY"], tags=", ".join(adapter["TAGS"]),
                   state="stalledUP", progress=1, completed=100, total_size=100,
                   tracker="https://t.audiences.me/announce")
        rows = [dict(row, state="stoppedUP"), dict(row, tracker="https://other.invalid"),
                dict(row, total_size=0, completed=0)]
        pool = adapter["report"](rows)["official_pool"]
        self.assertEqual(pool["counted_tasks"], 0)
        self.assertEqual(pool["uncounted_tasks"], 3)
        self.assertEqual(pool["uncounted_bytes"], 200)
        self.assertEqual(pool["uncounted_reasons"]["not_active_seeding"]["tasks"], 1)
        self.assertEqual(pool["uncounted_reasons"]["unverified_tracker"]["tasks"], 1)
        self.assertEqual(pool["uncounted_reasons"]["invalid_size"]["tasks"], 1)

    def test_expiry_guard_only_stops_pinned_incomplete_trial(self):
        rows = [dict(hash="abc", category=adapter["CATEGORY"], tags=", ".join(adapter["TAGS"]),
                     state="stalledDL", progress=0, amount_left=100)]
        trial = dict(hash="abc", free_until=20000)
        calls = []
        def api(path, data):
            calls.append((path, data))
        guard = adapter["guard_trial"]
        guard(rows, trial, 1, api)
        guard([dict(rows[0], hash="def"), dict(rows[0], progress=1)], trial, 19000, api)
        self.assertFalse(calls)
        guard(rows, trial, 19000, api)
        self.assertEqual(calls, [("torrents/stop", {"hashes": "abc"})])

    def test_shared_inventory_cache_filters_audiences_category(self):
        import json
        import time
        import tempfile
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "inventory.json"
            path.write_text(json.dumps({
                "schema_version": 1, "full_update": True,
                "observed_at": int(time.time()), "server_state": {"free_space_on_disk": 1},
                "torrents": {
                    "a": {"hash": "a", "category": adapter["CATEGORY"], "tags": ""},
                    "b": {"hash": "b", "category": "_iyuu", "tags": ""},
                },
            }))
            globals_ = adapter["read_cached_rows"].__globals__
            old = globals_["CACHE"]
            globals_["CACHE"] = path
            try:
                rows = adapter["read_cached_rows"]()
            finally:
                globals_["CACHE"] = old
            self.assertEqual([row["hash"] for row in rows], ["a"])

    def test_stale_shared_inventory_cache_raises_hold(self):
        import json
        import time
        import tempfile
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "inventory.json"
            path.write_text(json.dumps({
                "schema_version": 1, "full_update": True,
                "observed_at": int(time.time()) - adapter["CACHE_MAX_AGE"] - 1,
                "server_state": {"free_space_on_disk": 1}, "torrents": {},
            }))
            globals_ = adapter["read_cached_rows"].__globals__
            old = globals_["CACHE"]
            globals_["CACHE"] = path
            try:
                with self.assertRaisesRegex(RuntimeError, "stale"):
                    adapter["read_cached_rows"]()
            finally:
                globals_["CACHE"] = old

    def test_rolling_expiry(self):
        row = dict(hash="new", category=adapter["CATEGORY"], tags=", ".join(adapter["TAGS"]) +
                   ", _assessment, audiences-free-until-20000", state="stalledDL", progress=0, amount_left=50)
        calls = []
        adapter["guard_promotions"]([row, dict(row, progress=1), dict(row, category="other")],
                                    19000, lambda path, data: calls.append((path, data)))
        self.assertEqual(calls, [("torrents/stop", {"hashes": "new"})])

    def test_local_refill(self):
        needs = adapter["needs_refill"]
        row = dict(progress=0, amount_left=10, total_size=10, state="downloading",
                   tags="audiences-official", dlspeed=0, added_on=100, last_activity=100)
        stale = dict(row, state="stalledDL")
        self.assertFalse(needs([dict(row, amount_left=128 << 30)], 1000))
        self.assertTrue(needs([row], 1000))
        self.assertFalse(needs([row]*4, 1000))
        self.assertFalse(needs([stale]+[row]*3, 999))
        self.assertTrue(needs([stale]+[row]*3, 1000))
        self.assertFalse(needs([stale]*6, 1000))
        self.assertTrue(needs([row, dict(row, progress=1, amount_left=0)], 1000))
        self.assertFalse(needs([dict(row, total_size=2151 << 30)], 1000))

    def test_official_pool_floor_stops_refill_before_lease(self):
        row = dict(hash="official", category=adapter["CATEGORY"],
                   tags=", ".join(adapter["TAGS"]), state="stalledUP",
                   progress=1, completed=2 << 40, total_size=2 << 40,
                   tracker="https://t.audiences.me/announce", amount_left=0,
                   dlspeed=0, added_on=100, last_activity=100)
        self.assertFalse(adapter["needs_refill"]([row], 1000))

    def test_locked_guard_rechecks_and_never_stops_without_lock(self):
        import fcntl
        import tempfile
        guard = adapter["guard_locked"]
        row = dict(hash="abc", category=adapter["CATEGORY"], tags=", ".join(adapter["TAGS"]),
                   state="stalledDL", progress=0, amount_left=100)
        trials = [dict(hash="abc", free_until=1)]
        calls = []
        with tempfile.TemporaryDirectory() as folder:
            lock = Path(folder) / "client-local.lock"
            def api(path, data=None, **params):
                with lock.open("a") as another:
                    with self.assertRaises(BlockingIOError):
                        fcntl.flock(another, fcntl.LOCK_EX | fcntl.LOCK_NB)
                if data:
                    calls.append((path, data))
                return [current]
            with lock.open("a") as busy:
                fcntl.flock(busy, fcntl.LOCK_EX)
                self.assertEqual(guard([row], [], api, lock, 0), [row])
                with self.assertRaises(SystemExit):
                    guard([row], trials, api, lock, 0)
            current = dict(row, progress=1, amount_left=0)
            guard([row], trials, api, lock)
            self.assertFalse(calls)
            current = row
            guard([row], trials, api, lock)
            self.assertEqual(calls, [("torrents/stop", {"hashes": "abc"})])

    def test_rate_hold_expires_without_extending(self):
        import json
        import tempfile
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "rate.json"
            rate = dict(since=1, until=5000, total=1, attempts=[2], limits=1, reason="download_limit")
            path.write_text(json.dumps(rate))
            self.assertTrue(adapter["rate_hold"](path, 4999))
            self.assertFalse(adapter["rate_hold"](path, 5000))
            self.assertEqual(json.loads(path.read_text()), rate)

    def test_writer_lease_is_requested_only_when_admission_succeeds(self):
        import subprocess
        run = adapter["reserve_writer_lease"].__globals__["subprocess"].run
        try:
            adapter["reserve_writer_lease"].__globals__["subprocess"].run = lambda *args, **kwargs: subprocess.CompletedProcess(args[0], 0, '{"event":"reserved"}\n', '')
            self.assertTrue(adapter["reserve_writer_lease"]())
            adapter["reserve_writer_lease"].__globals__["subprocess"].run = lambda *args, **kwargs: subprocess.CompletedProcess(args[0], 1, '', '')
            self.assertFalse(adapter["reserve_writer_lease"]())
        finally:
            adapter["reserve_writer_lease"].__globals__["subprocess"].run = run
