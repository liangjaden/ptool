import contextlib
import io
import json
import tempfile
import time
import unittest
from unittest import mock
from pathlib import Path
from types import SimpleNamespace

import resource_admission
from resource_lease import LeaseStore


class AdmissionTest(unittest.TestCase):
    def write_fixture(self, folder):
        config = folder / "ptool.toml"
        config.write_text('[[clients]]\nname = "local"\ntype = "qbittorrent"\n'
                          'url = "http://localhost:8085"\nbrushMinDiskSpace = "50GiB"\n')
        cache = folder / "inventory.json"
        now = int(time.time())
        cache.write_text(json.dumps({
            "schema_version": 1, "full_update": True, "observed_at": now,
            "rid": 4, "server_state": {"free_space_on_disk": 200},
            "torrents": {"old": {"hash": "old", "category": "assessment-audiences",
                                   "tags": "site:audiences", "amount_left": 0,
                                   "added_on": now - 1000},
                         "new": {"hash": "new", "category": "assessment-audiences",
                                   "tags": "site:audiences, _assessment", "amount_left": 60,
                                   "added_on": now}}}))
        return config, cache, now

    def test_selected_rows_requires_category_tags_and_run_marker(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            config, cache, now = self.write_fixture(folder)
            with LeaseStore(folder / "leases.db") as store:
                lease = store.reserve("a", "assessment", "data", 100, 600,
                                      site="audiences", purpose="assessment", now=now,
                                      metadata={"selector_category": "assessment-audiences",
                                                "selector_tags": ["site:audiences"]})
            rows = resource_admission.selected_rows(lease, resource_admission.load_inventory(cache)["torrents"])
            self.assertEqual([row["hash"] for row in rows], ["new"])

    def test_reserve_fails_when_headroom_is_insufficient(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            config, cache, _ = self.write_fixture(folder)
            # The fixture's free-space and reserve are intentionally tiny.
            args = SimpleNamespace(config=config, cache=cache, db=folder / "leases.db",
                                   audit_log=folder / "audit.jsonl", max_age=900,
                                   lock_timeout=1, lease_id="a", owner="assessment",
                                   volume="data", site="audiences", purpose="assessment",
                                   bytes=200, ttl=600, selector_category="assessment-audiences",
                                   selector_tags="site:audiences")
            with self.assertRaises(resource_admission.CapacityError):
                resource_admission.reserve(args)

    def test_required_site_gate_fails_closed_for_systemd_execstartpre(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            config, cache, _ = self.write_fixture(folder)
            args = SimpleNamespace(config=config, cache=cache, db=folder / "leases.db",
                                   audit_log=folder / "audit.jsonl", max_age=900,
                                   lock_timeout=1, lease_id="a", owner="brush",
                                   volume="data", site="mteam", purpose="ordinary-brush",
                                   bytes=100, ttl=600, selector_category="_brush",
                                   selector_tags="site:mteam", require_site_enabled=True)
            output = io.StringIO()
            with mock.patch.object(resource_admission.Path, "glob", return_value=[]):
                with contextlib.redirect_stdout(output):
                    with self.assertRaises(resource_admission.LeaseError):
                        resource_admission.reserve(args)
            self.assertEqual(output.getvalue().count('"event": "hold"'), 1)
            self.assertIn('"event": "hold_site_gate"',
                          (folder / "audit.jsonl").read_text())

    def test_reconcile_releases_completed_task(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            config, cache, now = self.write_fixture(folder)
            # Make the only matching task complete before reconciliation.
            payload = json.loads(cache.read_text())
            payload["torrents"]["new"]["amount_left"] = 0
            cache.write_text(json.dumps(payload))
            db = folder / "leases.db"
            with LeaseStore(db) as store:
                store.reserve("a", "assessment", "data", 100, 600,
                              site="audiences", purpose="assessment", now=now,
                              metadata={"selector_category": "assessment-audiences",
                                        "selector_tags": ["site:audiences"]})
            args = SimpleNamespace(config=config, cache=cache, db=db,
                                   audit_log=folder / "audit.jsonl", max_age=900,
                                   lock_timeout=1, grace=0)
            resource_admission.reconcile(args)
            with LeaseStore(db) as store:
                self.assertEqual(store.active_summary()["total_count"], 0)
