import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import snapshot


class AllocationTest(unittest.TestCase):
    def test_iyuu_pending_marker_is_classified_even_without_spacing_or_active_marker(self):
        def task(category, tags):
            return dict(category=category, tags=tags, size=100, amount_left=0,
                        upspeed=0, state="stalledUP")

        sync = dict(full_update=True, server_state=dict(free_space_on_disk=200),
                    torrents={"pending": task("_iyuu", "site:hh,_xseed_pending")})
        data = snapshot.summarize(sync, {"hh"}, 50)
        self.assertEqual(data["pools"]["hh"]["iyuu"]["tasks"], 1)

    def test_empty_newcomer_pool(self):
        data = dict(pools={}, qingwa=None, assessment_sites=["audiences"], hh_account=None)
        self.assertEqual(snapshot.shadow_plan(data)["lifecycle_priority"]["audiences"], 0)

    def test_only_active_qbittorrent_contributes_to_headroom(self):
        requests = MagicMock()
        session = requests.Session.return_value.__enter__.return_value
        session.headers = {}
        session.post.return_value.status_code = 200
        session.post.return_value.text = "Ok."
        session.get.return_value.json.return_value = {
            "full_update": True, "torrents": {}, "server_state": {"free_space_on_disk": 54 * 2**30}}
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            cfg = folder / "ptool.toml"
            cfg.write_text('sites = []\n[[clients]]\nname = "tr"\ntype = "transmission"\n'
                           '[[clients]]\nname = "local"\ntype = "qbittorrent"\n'
                           'url = "http://localhost:8080"\nbrushMinDiskSpace = "50GiB"\n')
            with patch.dict("sys.modules", requests=requests), patch.object(snapshot, "read_qingwa", return_value=None):
                data = snapshot.snapshot(cfg, folder)
        requests.Session.assert_called_once_with()
        self.assertEqual(data["active_client"], {"name": "local", "type": "qbittorrent"})
        self.assertEqual(data["other_clients"], {})
        self.assertEqual(data["headroom_after_visible_clients_before_unseen_bytes"], 4 * 2**30)
        self.assertEqual(session.headers["Referer"], "http://localhost:8080/")

    def test_shared_inventory_cache_avoids_a_second_qb_read(self):
        import time
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            cfg = folder / "ptool.toml"
            cfg.write_text('sites = []\n[[clients]]\nname = "local"\n'
                           'type = "qbittorrent"\nurl = "http://localhost:8080"\n'
                           'brushMinDiskSpace = "50GiB"\n')
            cache = folder / "inventory.json"
            cache.write_text(json.dumps({
                "schema_version": 1, "full_update": True,
                "observed_at": int(time.time()), "rid": 4,
                "server_state": {"free_space_on_disk": 54 * 2**30},
                "torrents": {},
            }))
            with patch.object(snapshot, "client_lock") as lock, \
                    patch.object(snapshot, "read_qingwa", return_value=None):
                data = snapshot.snapshot(cfg, folder, cache, 900)
            lock.assert_not_called()
            self.assertEqual(data["inventory_source"]["kind"], "shared_cache")
            self.assertEqual(data["inventory_source"]["rid"], 4)

    def test_stale_shared_inventory_cache_fails_closed(self):
        import time
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            cfg = folder / "ptool.toml"
            cfg.write_text('sites = []\n[[clients]]\nname = "local"\n'
                           'type = "qbittorrent"\nurl = "http://localhost:8080"\n'
                           'brushMinDiskSpace = "50GiB"\n')
            cache = folder / "inventory.json"
            cache.write_text(json.dumps({
                "schema_version": 1, "full_update": True,
                "observed_at": int(time.time()) - 901, "rid": 4,
                "server_state": {"free_space_on_disk": 54 * 2**30},
                "torrents": {},
            }))
            with self.assertRaisesRegex(ValueError, "stale"):
                snapshot.snapshot(cfg, folder, cache, 900)

    def test_active_resource_leases_reduce_capacity_headroom(self):
        import time
        from resource_lease import LeaseStore
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            cfg = folder / "ptool.toml"
            cfg.write_text('sites = []\n[[clients]]\nname = "local"\n'
                           'type = "qbittorrent"\nurl = "http://localhost:8080"\n'
                           'brushMinDiskSpace = "50GiB"\n')
            cache = folder / "inventory.json"
            cache.write_text(json.dumps({
                "schema_version": 1, "full_update": True,
                "observed_at": int(time.time()), "rid": 4,
                "server_state": {"free_space_on_disk": 54 * 2**30},
                "torrents": {},
            }))
            leases = folder / "leases.db"
            with LeaseStore(leases) as store:
                store.reserve("a", "assessment", "data", 2 * 2**30, 3600,
                              now=int(time.time()))
            with patch.object(snapshot, "read_qingwa", return_value=None):
                data = snapshot.snapshot(cfg, folder, cache, 900, leases)
            self.assertEqual(data["resource_leases"]["total_bytes"], 2 * 2**30)
            plan = snapshot.global_allocation_plan(data, pressure_headroom_bytes=5 * 2**30)
            self.assertEqual(plan["reserved_lease_bytes"], 2 * 2**30)
            self.assertEqual(plan["headroom_bytes"], 2 * 2**30)

    def test_client_lock_is_released_after_observation(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "ptool.toml"
            with snapshot.client_lock(config, timeout=0.1):
                pass
            with snapshot.client_lock(config, timeout=0.1):
                pass

    def test_review_order_excludes_official_and_respects_slot_and_floor(self):
        data = dict(pools={"hh": {"ordinary_brush": {"logical_bytes": 12},
                                  "official": {"seeding_bytes": 200}},
                           "mteam": {"ordinary_brush": {"seeding_bytes": 2**40 + 5}}},
                    qingwa=dict(no_add=False, mode="counted-download", age_wait_days=0,
                                download_budget_bytes=2048, downloading_slots=2))
        plan = snapshot.shadow_plan(data)
        self.assertEqual([d["review_pool_bytes"] for d in plan["donor_review_order"]], [12, 5])
        self.assertEqual(plan["qingwa_next"], "await_download_slot")
        self.assertEqual(plan["verified_transfer_bytes"], 0)
        data["pools"]["mteam"]["ordinary_brush"]["seeding_bytes"] = 2**40
        data["qingwa"] = None
        self.assertEqual(len(snapshot.shadow_plan(data)["donor_review_order"]), 1)
        self.assertEqual(snapshot.shadow_plan(data)["qingwa_next"], "await_fresh_account")

    def test_hh_actual_download_does_not_cover_charged_gap(self):
        data = dict(pools={}, qingwa=None, hh_account=dict(joined="2025-08-18",
                    observed_at=1796018400, points=1267035.1,
                    counted_download_bytes=round(347.26 * 2**30), actual_download_bytes=87 * 2**40))
        h = snapshot.shadow_plan(data)["hh_maintenance"]
        self.assertEqual(h["days_to_80_weeks"], 91)
        self.assertAlmostEqual(h["counted_gap_bytes"] / 2**30, 1188.74)
        self.assertAlmostEqual(h["points_per_hour_to_maturity"], 15.09, places=2)

    def test_hh_official_is_separate_and_ambiguous_tasks_still_reserve_space(self):
        def task(category, tags, left=0):
            return dict(category=category, tags=tags, size=100, amount_left=left,
                        upspeed=0, state="pausedDL" if left else "stalledUP")

        sync = dict(full_update=True, server_state=dict(free_space_on_disk=200),
                    torrents={"a": task("官保", "site:hh"), "b": task("official-seeding-hh", "site:hh"),
                              "c": task("_brush", "site:hh"), "d": task("官保", "site:hh, site:zmpt", 70)})
        data = snapshot.summarize(sync, {"hh", "zmpt"}, 50)
        self.assertEqual(data["pools"]["hh"]["official"]["seeding_bytes"], 200)
        self.assertEqual(data["pools"]["hh"]["ordinary_brush"]["tasks"], 1)
        self.assertEqual(data["pools"]["unassigned"]["other"]["remaining_bytes"], 70)
        self.assertEqual(data["headroom_before_unseen_commitments_bytes"], 80)
        sync["full_update"] = False
        with self.assertRaises(ValueError):
            snapshot.summarize(sync, {"hh"}, 0)

    def test_account_growth_uses_site_counters_and_rounding_bounds(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            a = dict(observed_at=10000, account="one", counted_download_lower=0,
                     counted_download_upper=100, points=10, points_gap=200, charged_download_gap_bytes=200)
            first = dict(qingwa=a, observed_at=10000)
            path = snapshot.write_snapshot(folder, first)
            self.assertEqual(json.loads(path.read_text()), first)
            with self.assertRaises(FileExistsError):
                snapshot.write_snapshot(folder, first)
            last = dict(qingwa=dict(a, observed_at=10000 + 86400, counted_download_lower=200,
                                    counted_download_upper=205, points=58))
            rates = snapshot.rolling_progress(folder, last)
            self.assertEqual(rates["observed_points_per_hour"], 2)
            self.assertEqual(rates["charged_gap_days"], 2)
            last["qingwa"]["account"] = "two"
            self.assertIsNone(snapshot.rolling_progress(folder, last))

    def test_legacy_faq_zero_stage_is_not_newcomer_priority(self):
        data = dict(pools={"ubits": {}}, qingwa=None,
                    rule_snapshots={"ubits": {"fresh": True, "RetentionStage": 0}},
                    hh_account=None)
        plan = snapshot.shadow_plan(data)
        self.assertEqual(plan["lifecycle_priority"]["ubits"], 5)
        self.assertFalse(plan["executor_policy"]["ubits"]["enabled"])

    def test_qingwa_retention_observation_is_not_newcomer_assessment(self):
        data = dict(pools={"qingwa": {}}, qingwa=dict(no_add=False, mode="counted-download",
                    age_wait_days=0, download_budget_bytes=0, assessment_active=False,
                    retained=False), rule_snapshots={},
                    hh_account=None)
        plan = snapshot.shadow_plan(data)
        self.assertEqual(plan["lifecycle_priority"]["qingwa"], 5)

    def test_configured_assessment_site_overrides_legacy_faq_stage(self):
        data = dict(pools={"ubits": {}}, qingwa=None, assessment_sites=["ubits"],
                    rule_snapshots={"ubits": {"fresh": True, "RetentionStage": 0}},
                    hh_account=None)
        self.assertEqual(snapshot.shadow_plan(data)["lifecycle_priority"]["ubits"], 0)

    def test_stale_account_data_pauses_site(self):
        data = dict(pools={"nicept": {}}, qingwa=None, observed_at=100 * 86400,
                    account_states={"nicept": {"observed_at": 100 * 86400,
                                                "data_updated_at": 90 * 86400,
                                                "weeks": 1, "next_weeks": 5,
                                                "download_bytes": 0, "next_download_bytes": 1,
                                                "ratio": 1, "next_ratio": 2,
                                                "points": 0, "next_points": 1}},
                    rule_snapshots={}, hh_account=None)
        plan = snapshot.shadow_plan(data)
        self.assertEqual(plan["paused_sites"], ["nicept"])
        self.assertEqual(plan["executor_policy"]["nicept"]["reason"], "account_data_stale")

    def test_reclaim_report_keeps_protected_kinds_separate(self):
        data = dict(pools={"hh": {"ordinary_brush": {"tasks": 3, "logical_bytes": 300,
                                                         "seeding_bytes": 200},
                                  "official": {"tasks": 7}}},
                    qingwa=None, rule_snapshots={}, hh_account=None)
        report = snapshot.shadow_plan(data)["reclaim_candidates"]["hh"]
        self.assertEqual(report["tasks"], 3)
        self.assertEqual(report["seeding_bytes"], 200)
        self.assertEqual(report["protected_kinds"], {"official": 7})

    def test_dynamic_official_is_separate_from_official_pool(self):
        def task(category, tags):
            return dict(category=category, tags=tags, size=100, amount_left=0,
                        upspeed=0, state="stalledUP")

        sync = dict(full_update=True, server_state=dict(free_space_on_disk=200),
                    torrents={"a": task("official-seeding-hh", "site:hh, _official_point"),
                              "b": task("dynamic-seeding-hh", "site:hh, _dynamic_official")})
        data = snapshot.summarize(sync, {"hh"}, 50)
        self.assertEqual(data["pools"]["hh"]["official"]["tasks"], 1)
        self.assertEqual(data["pools"]["hh"]["dynamic_official"]["tasks"], 1)

    def test_global_plan_preserves_floor_and_ranks_dynamic_official_highest(self):
        data = dict(
            free_bytes=50, reserve_bytes=50,
            total={"remaining_bytes": 0},
            allocation={"lifecycle_priority": {"maintenance": 5}},
            pools={"maintenance": {
                "ordinary_brush": {"tasks": 2, "logical_bytes": 20, "seeding_bytes": 20},
                "official": {"tasks": 2, "logical_bytes": 30, "seeding_bytes": 30},
                "dynamic_official": {"tasks": 2, "logical_bytes": 40, "seeding_bytes": 40},
            }})
        plan = snapshot.global_allocation_plan(data, site_floor_count=1, pressure_headroom_bytes=5)
        self.assertEqual(plan["allocation_mode"], "pressure_review")
        self.assertTrue(plan["release_allowed"])
        self.assertEqual([x["kind"] for x in plan["reclaim_order"]],
                         ["ordinary_brush", "official", "dynamic_official"])
        self.assertEqual([x["releasable_tasks"] for x in plan["reclaim_order"]], [2, 2, 1])
        self.assertEqual(sum(x["releasable_tasks"] for x in plan["reclaim_order"]), 5)
        self.assertTrue(plan["physical_release_requires_asset_check"])

        data["free_bytes"] = 100
        plan = snapshot.global_allocation_plan(data, site_floor_count=1, pressure_headroom_bytes=5)
        self.assertEqual(plan["allocation_mode"], "capacity_available")
        self.assertFalse(plan["release_allowed"])
        self.assertEqual(plan["reclaim_order"], [])

    def test_global_plan_protects_lifecycle_obligations(self):
        data = dict(
            free_bytes=0, reserve_bytes=0, total={"remaining_bytes": 0},
            allocation={"lifecycle_priority": {"new": 0}},
            pools={"new": {"ordinary_brush": {"tasks": 3, "logical_bytes": 9,
                                                   "seeding_bytes": 9}}})
        plan = snapshot.global_allocation_plan(data, site_floor_count=1, pressure_headroom_bytes=5)
        self.assertEqual(plan["reclaim_order"], [])
        self.assertEqual(plan["admission_order"][0]["site"], "new")

    def test_global_plan_holds_unverified_site_evidence(self):
        data = dict(
            free_bytes=0, reserve_bytes=0, total={"remaining_bytes": 0},
            allocation={"lifecycle_priority": {"unknown": 5},
                        "executor_policy": {"unknown": {"enabled": False}}},
            pools={"unknown": {"official": {"tasks": 3, "logical_bytes": 9,
                                                  "seeding_bytes": 9}}})
        plan = snapshot.global_allocation_plan(data, site_floor_count=1, pressure_headroom_bytes=5)
        self.assertEqual(plan["reclaim_order"], [])
        self.assertEqual(plan["sites"]["unknown"]["kinds"][0]["reason"],
                         "site_evidence_unverified")
