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
