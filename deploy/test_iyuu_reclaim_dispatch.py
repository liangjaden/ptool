import importlib.util
import tempfile
import unittest
from pathlib import Path


SPEC = importlib.util.spec_from_file_location(
    "iyuu_reclaim_dispatch", Path(__file__).with_name("iyuu-reclaim-dispatch.py"))
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class ReclaimDispatchTest(unittest.TestCase):
    def test_no_pressure_keeps_everything(self):
        self.assertIsNone(MODULE.plan_reclaim(72 * MODULE.GIB, 50 * MODULE.GIB, 16 * MODULE.GIB))

    def test_pressure_is_bounded_and_protects_pending_space(self):
        plan = MODULE.plan_reclaim(50 * MODULE.GIB, 50 * MODULE.GIB, 64 * MODULE.GIB)
        self.assertEqual(plan["protected_pending_bytes"], 64 * MODULE.GIB)
        self.assertEqual(plan["target_bytes"], 119 * MODULE.GIB)
        self.assertEqual(plan["demand_bytes"], 8 * MODULE.GIB)

    def test_legacy_pending_cap_is_explicit_only(self):
        plan = MODULE.plan_reclaim(
            50 * MODULE.GIB, 50 * MODULE.GIB, 64 * MODULE.GIB,
            pending_cap_bytes=16 * MODULE.GIB,
        )
        self.assertEqual(plan["protected_pending_bytes"], 16 * MODULE.GIB)

    def test_small_pressure_requests_only_the_missing_bytes(self):
        plan = MODULE.plan_reclaim(54 * MODULE.GIB, 50 * MODULE.GIB, 0)
        self.assertEqual(plan["demand_bytes"], MODULE.GIB)

    def test_invalid_accounting_fails_closed(self):
        with self.assertRaises(ValueError):
            MODULE.plan_reclaim(-1, 50, 0)
        with self.assertRaises(ValueError):
            MODULE.plan_reclaim(100, 50, True)

    def test_extracts_free_space_from_qb_server_state(self):
        self.assertIsNone(MODULE.extract_free_space({"up_info_data": 1}))
        self.assertEqual(
            MODULE.extract_free_space({"free_space_on_disk": 2212910166016}),
            2212910166016,
        )
        self.assertEqual(
            MODULE.extract_free_space({"server_state": {"free_space_on_disk": 9}}),
            None,
        )

    def test_local_client_rejects_remote_endpoint(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "ptool.toml"
            path.write_text('[[clients]]\nname="local"\ntype="qbittorrent"\n'
                            'url="https://remote.invalid"\nbrushMinDiskSpace="50GiB"\n')
            with self.assertRaises(ValueError):
                MODULE.load_local_client(path)
