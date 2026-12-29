import importlib.util
import json
import tempfile
import unittest
from pathlib import Path


spec = importlib.util.spec_from_file_location(
    "qb_inventory_cache", Path(__file__).with_name("qb-inventory-cache.py"))
cache = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cache)


def row(digest, size=100, left=0):
    return {"hash": digest, "size": size, "amount_left": left,
            "category": "_brush", "tags": "site:hh", "state": "stalledUP"}


class InventoryCacheTest(unittest.TestCase):
    def test_full_update_materializes_and_normalizes_hashes(self):
        result = cache.apply_sync_delta(None, {
            "full_update": True, "rid": 7,
            "server_state": {"free_space_on_disk": 500},
            "torrents": {"ABC": row("ABC")},
        })
        self.assertTrue(result["full_update"])
        self.assertEqual(result["rid"], 7)
        self.assertEqual(result["task_count"], 1)
        self.assertEqual(result["torrents"]["abc"]["hash"], "abc")

    def test_delta_requires_a_full_base_and_applies_changes(self):
        base = cache.apply_sync_delta(None, {
            "full_update": True, "rid": 2,
            "server_state": {"free_space_on_disk": 500},
            "torrents": {"a": row("a"), "b": row("b")},
        })
        result = cache.apply_sync_delta(base, {
            "full_update": False, "rid": 3,
            "server_state": {"free_space_on_disk": 450},
            "torrents": {"a": row("a", left=10), "c": row("c")},
            "torrents_removed": ["b"],
        })
        self.assertEqual(set(result["torrents"]), {"a", "c"})
        self.assertEqual(result["torrents"]["a"]["amount_left"], 10)
        self.assertEqual(result["server_state"]["free_space_on_disk"], 450)
        with self.assertRaisesRegex(ValueError, "full base"):
            cache.apply_sync_delta(None, {
                "full_update": False, "rid": 1,
                "server_state": {"free_space_on_disk": 1},
                "torrents": {}, "torrents_removed": [],
            })

    def test_snapshot_rejects_stale_or_incomplete_data(self):
        good = cache.apply_sync_delta(None, {
            "full_update": True, "rid": 1,
            "server_state": {"free_space_on_disk": 100}, "torrents": {},
        })
        good["observed_at"] = 100
        self.assertEqual(cache.validate_snapshot(good, now=101, max_age=1)["task_count"], 0)
        with self.assertRaisesRegex(ValueError, "stale"):
            cache.validate_snapshot(good, now=102, max_age=1)
        good["full_update"] = False
        with self.assertRaisesRegex(ValueError, "not complete"):
            cache.validate_snapshot(good, now=100)

    def test_write_is_atomic_and_read_validates(self):
        snapshot = cache.apply_sync_delta(None, {
            "full_update": True, "rid": 4,
            "server_state": {"free_space_on_disk": 100}, "torrents": {},
        })
        snapshot["observed_at"] = 10
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "inventory.json"
            cache.write_snapshot(path, snapshot)
            self.assertEqual(cache.read_snapshot(path, now=10)["rid"], 4)
            self.assertFalse(list(Path(folder).glob(".inventory-*")))
            self.assertEqual(json.loads(path.read_text())["schema_version"], 1)

    def test_local_client_rejects_remote_endpoint(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "ptool.toml"
            path.write_text('[[clients]]\nname="local"\ntype="qbittorrent"\n'
                            'url="http://example.invalid:8080"\n')
            with self.assertRaisesRegex(ValueError, "only local"):
                cache.parse_local_client(path)

