import datetime as dt
import importlib.util
import pathlib
import tempfile
import unittest
from unittest import mock

spec=importlib.util.spec_from_file_location("iyuu",pathlib.Path(__file__).with_name("iyuu-schedule.py"))
iyuu=importlib.util.module_from_spec(spec)
spec.loader.exec_module(iyuu)

class Schedule(unittest.TestCase):
    def test_split_tags_accepts_qb_csv_with_or_without_spaces(self):
        self.assertEqual(iyuu.split_tags("site:hh,_xseed_pending, iyuu-managed"),
                         ["site:hh", "_xseed_pending", "iyuu-managed"])
        self.assertEqual(iyuu.split_tags(""), [])

    def test_shared_inventory_rows_are_used_when_fresh(self):
        import json
        import time
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "inventory.json"
            path.write_text(json.dumps({
                "schema_version": 1, "full_update": True,
                "observed_at": int(time.time()), "rid": 3,
                "server_state": {"free_space_on_disk": 10},
                "torrents": {
                    "a": {"hash": "a", "category": "_iyuu",
                          "tags": "site:hh,_xseed", "state": "stalledUP"},
                    "b": {"hash": "b", "category": "_brush",
                          "tags": "site:hh", "state": "stalledUP"},
                },
            }))
            with mock.patch.object(iyuu, "CACHE", path):
                rows = iyuu.read_cached_rows()
            self.assertEqual([item["hash"] for item in rows], ["a", "b"])

    def test_stale_shared_inventory_is_a_hold(self):
        import json
        import time
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "inventory.json"
            path.write_text(json.dumps({
                "schema_version": 1, "full_update": True,
                "observed_at": int(time.time()) - iyuu.CACHE_MAX_AGE - 1,
                "server_state": {"free_space_on_disk": 10}, "torrents": {},
            }))
            with mock.patch.object(iyuu, "CACHE", path):
                with self.assertRaisesRegex(RuntimeError, "stale"):
                    iyuu.read_cached_rows()

    def test_schedule(self):
        now=dt.datetime(2026,12,23,4,20)
        self.assertEqual(iyuu.plan({},now,True),"wait")
        self.assertEqual(iyuu.plan({},now.replace(minute=19),False),"review")
        self.assertEqual(iyuu.plan({},now,False),"full")
        state={"full":"2026-12-20"}
        self.assertEqual(iyuu.plan(state,now,False),"delta")
        self.assertEqual(iyuu.plan(state,now+dt.timedelta(days=4),False),"full")
        state["attempt"]="2026-12-23"
        self.assertEqual(iyuu.plan(state,now,False),"review")
        state.update(apply_review_pending=True, review_due=int(now.timestamp())-1)
        self.assertEqual(iyuu.plan(state,now,False),"review")
        state["review_due"] = int(now.timestamp()) + 600
        self.assertEqual(iyuu.plan(state,now,False),"wait")

    def test_mismatch_review_has_its_own_due_clock(self):
        now = 1000
        self.assertFalse(iyuu.mismatch_review_due({}, now))
        self.assertFalse(iyuu.mismatch_review_due({"mismatch_review_pending": True,
                                                   "mismatch_review_due": 1100}, now))
        self.assertTrue(iyuu.mismatch_review_due({"mismatch_review_pending": True,
                                                  "mismatch_review_due": 900}, now))
        self.assertTrue(iyuu.mismatch_review_due({"mismatch_review_pending": True,
                                                  "recovery_started_at": 300}, now))

    def test_due_mismatch_is_not_suppressed_by_same_day_review_marker(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            iyuu.DIR = root
            iyuu.INITIAL = root / "missing-initial.log"
            today = str(dt.date.today())
            iyuu.write("schedule.json", json.dumps({
                "attempt": today, "review": today, "mismatch_review_pending": True,
                "mismatch_review_due": 1, "backlog": {}, "holds": []
            }))
            db = iyuu.store()
            with mock.patch.object(iyuu, "live", return_value=False), \
                    mock.patch.object(iyuu, "rows", return_value=[]), \
                    mock.patch.object(iyuu, "start_recovery") as start:
                iyuu.cycle(db)
                start.assert_called_once()
            state = iyuu.load("schedule.json")
            self.assertGreater(state["mismatch_review_due"], 1)
            self.assertIn("mismatch保护复核已安排", state["result"])
            db.close()

    def test_stats(self):
        with tempfile.TemporaryDirectory() as tmp:
            iyuu.DIR=pathlib.Path(tmp)
            db=iyuu.store()
            now=dt.datetime.now()
            task=dict(hash="abc",tags="site:hh,_xseed",state="stalledUP",added_on=now.timestamp(),uploaded=12,downloaded=0,size=512,tracker="ok")
            for up in [12,12,23]:
                task["uploaded"]=up
                iyuu.summarize([task],now,db)
            self.assertEqual(db.execute("select added,up from daily").fetchone(),(1,23))
            task["uploaded"]=28
            task["downloaded"]=1
            self.assertEqual(iyuu.summarize([task],now+dt.timedelta(days=1),db)["alerts"],1)
            self.assertEqual(db.execute("select added,up,down from daily order by day desc").fetchone(),(0,5,1))
            db.close()

class RetryPlan(unittest.TestCase):
    def test_recovery_outcome_separates_confirmed_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            iyuu.DIR=pathlib.Path(tmp)
            path=iyuu.DIR/iyuu.RECOVERY_LOG
            path.write_text("old result\n")
            state={"recovery_log_offset":path.stat().st_size}
            with path.open("a") as stream:
                stream.write("Pending held: confirmed mismatch\n")
            self.assertEqual(iyuu.recovery_outcome(state),"confirmed_mismatch_only")
            with path.open("a") as stream:
                stream.write("Error: xseed verification is unknown; keep it paused\n")
            self.assertEqual(iyuu.recovery_outcome(state),"unknown")

    def test_recovery_outcome_waits_for_new_log(self):
        with tempfile.TemporaryDirectory() as tmp:
            iyuu.DIR=pathlib.Path(tmp)
            path=iyuu.DIR/iyuu.RECOVERY_LOG
            path.write_text("already reviewed\n")
            state={"recovery_log_offset":path.stat().st_size}
            self.assertEqual(iyuu.recovery_outcome(state),"pending")

    def test_cache_only(self):
        now=dt.datetime(2026,12,24,10,0)
        start=int(now.timestamp())
        backlog=iyuu.retry_state([f"Backlog zmpt remaining=20 deferred=3 reason=timeout until={start+900}\n"],start)
        state=dict(attempt=str(now.date()),**backlog)
        self.assertEqual(iyuu.plan(state,now,False),"review")
        self.assertEqual(iyuu.plan(state,now+dt.timedelta(minutes=30),False),"cache")
        self.assertEqual(iyuu.plan(state,now+dt.timedelta(minutes=30),True),"wait")
        self.assertEqual(iyuu.retry_state([],start)["retry_at"],0)
        self.assertEqual(iyuu.retry_state(["Backlog hh remaining=1 deferred=1 reason= until=8000"],100)["retry_at"],8000)

    def test_resume_only_reads_cache_and_holds_auth(self):
        from unittest.mock import patch
        from types import SimpleNamespace
        import json
        with tempfile.TemporaryDirectory() as tmp, patch.object(iyuu,"DIR",pathlib.Path(tmp)), patch.object(iyuu,"live",return_value=False), patch.object(iyuu,"rows",return_value=[]), patch.object(iyuu,"INITIAL",pathlib.Path(tmp)/"absent"):
            db=iyuu.store()
            today=str(dt.date.today())
            iyuu.write("schedule.json",json.dumps(dict(attempt=today,retry_at=1,holds=["existing"])))
            iyuu.write(today+"-apply.log","AuthHold cleared\n")
            def run(args,stdout,stderr):
                self.assertEqual(args[args.index("--request-server")+1],"no")
                self.assertEqual(args[args.index("--exclude-sites")+1],"existing")
                self.assertNotIn("--scan",args)
                stdout.write("AuthHold newlyexpired\nBacklog hh remaining=32 deferred=3 reason=timeout until=900\nQueueComplete\n")
                return SimpleNamespace(returncode=0)
            with patch.object(iyuu.subprocess,"run",side_effect=run) as call:
                iyuu.cycle(db)
                call.assert_called_once()
            state=iyuu.load("schedule.json")
            self.assertEqual(state["holds"],["existing","newlyexpired"])
            self.assertEqual(state["backlog"]["hh"]["remaining"],32)
            self.assertGreater(state["retry_at"],0)
            db.close()

    def test_inventory_failure_preserves_progress(self):
        old={"zmpt":{"until":50,"remaining":42}}
        for lines,code,next_due in [(["InventoryUnavailable"],1,700),([],0,0),(["BatchHold hh"],1,0)]:
            state={"backlog":old.copy()}
            self.assertFalse(iyuu.finish_apply(state,lines,code,[],10,100))
            self.assertEqual(state["backlog"],old)
            self.assertEqual(state["retry_at"],next_due)

    def test_unknown_apply_enters_review_without_retrying_write(self):
        state={"backlog":{"hh":{"remaining":3,"deferred":0,"reason":"","until":50}}}
        self.assertFalse(iyuu.finish_apply(state,["fatal transport exit"],1,[],10,100))
        self.assertTrue(state["apply_review_pending"])
        self.assertEqual(state["retry_at"],0)
        self.assertEqual(state["review_due"],100+iyuu.REVIEW_INTERVAL)

    def test_site_due_merge(self):
        state={"backlog":{"zmpt":{"until":5},"hh":{"until":1000}}}
        sites=iyuu.due_sites(state,10)
        self.assertEqual(sites,["zmpt"])
        self.assertTrue(iyuu.finish_apply(state,["QueueComplete"],0,sites,10,100))
        self.assertEqual(state["backlog"],{"hh":{"until":1000}})
        self.assertEqual(state["retry_at"],1000)

    def test_transient_client_timeout(self):
        from unittest.mock import patch
        from types import SimpleNamespace
        import sys
        errors=SimpleNamespace(Timeout=TimeoutError,ConnectionError=ConnectionError)
        with patch.dict(sys.modules,{"requests":errors}),patch.object(iyuu,"read_rows",side_effect=[TimeoutError(),[1]]),patch.object(iyuu.time,"sleep"):
            self.assertEqual(iyuu.rows(),[1])

    def test_isolation_and_deferred_full(self):
        state={}
        lines=["Isolated qingwa lane=fast","FullDeferred zmpt","ApplyFailed mteam stage=source-read","QueueComplete"]
        self.assertTrue(iyuu.finish_apply(state,lines,0,[],10,100))
        self.assertEqual(state["review_due"],700)
        self.assertEqual(set(state["backlog"]),{"zmpt","mteam"})
        self.assertEqual(state["retry_at"],1900)

    def test_tracker_monitor_forgets_recovered(self):
        from unittest.mock import patch,Mock
        with tempfile.TemporaryDirectory() as tmp, patch.object(iyuu,"DIR",pathlib.Path(tmp)):
            q=Mock()
            q.get.return_value.json.return_value=[dict(url="https://example.invalid",status=3)]
            items=[dict(state="stalledUP",hash=str(i),tracker="") for i in range(8)]
            iyuu.check_trackers(q,"local/",items)
            self.assertEqual(q.get.call_count,4)
            self.assertEqual(iyuu.load("tracker.json")["0"]["status"],"updating")
            items[0]["tracker"]="active"
            iyuu.check_trackers(q,"local/",items)
            self.assertNotIn("0",iyuu.load("tracker.json"))

    def test_observation_recovery_excludes_unknown_writes(self):
        for stage in ("observe","submit","resume"):
            state={"backlog":{"qingwa":{"until":100}}}
            lines=[f"BatchHold qingwa stage={stage} lane=full","Error: xseed verification is unknown; keep it paused: context deadline exceeded"]
            self.assertFalse(iyuu.finish_apply(state,lines,1,[],10,100))
            self.assertEqual(bool(state.get("verify_pause")),stage=="observe")
            self.assertEqual(state["retry_at"],700 if stage=="observe" else 0)
            self.assertIn("qingwa",state["backlog"])
