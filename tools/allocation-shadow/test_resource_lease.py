import tempfile
import unittest
from pathlib import Path

import resource_lease


class LeaseTest(unittest.TestCase):
    def test_reservation_is_idempotent_and_counts_by_volume(self):
        with tempfile.TemporaryDirectory() as folder:
            with resource_lease.LeaseStore(Path(folder) / "leases.db") as store:
                first = store.reserve("a", "assessment", "data", 100, 60,
                                      site="audiences", purpose="official",
                                      now=10, metadata={"phase": "pending"})
                again = store.reserve("a", "assessment", "data", 100, 60,
                                      site="audiences", purpose="official",
                                      now=20)
                self.assertEqual(first["lease_id"], again["lease_id"])
                self.assertEqual(store.active_summary(now=20)["total_bytes"], 100)
                store.reserve("b", "iyuu", "other", 25, 60, now=20)
                summary = store.active_summary(now=20)
                self.assertEqual(summary["by_volume"]["other"]["bytes"], 25)
                self.assertEqual(summary["total_count"], 2)

    def test_capacity_is_atomic_and_expiry_releases_space(self):
        with tempfile.TemporaryDirectory() as folder:
            with resource_lease.LeaseStore(Path(folder) / "leases.db") as store:
                store.reserve("a", "brush", "data", 80, 10, capacity_bytes=100, now=1)
                with self.assertRaises(resource_lease.CapacityError):
                    store.reserve("b", "iyuu", "data", 30, 10, capacity_bytes=100, now=2)
                self.assertEqual(store.active_summary(now=11)["total_bytes"], 0)
                store.reserve("b", "iyuu", "data", 30, 10, capacity_bytes=100, now=11)
                self.assertEqual(store.active_summary(now=11)["total_bytes"], 30)

    def test_release_and_conflicting_reuse_are_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            with resource_lease.LeaseStore(Path(folder) / "leases.db") as store:
                store.reserve("a", "brush", "data", 10, 60, now=1)
                self.assertTrue(store.release("a", now=2))
                self.assertFalse(store.release("a", now=2))
                reopened = store.reserve("a", "brush", "data", 12, 60, now=3)
                self.assertEqual(reopened["state"], resource_lease.ACTIVE)
                self.assertEqual(reopened["bytes"], 12)
                with self.assertRaisesRegex(resource_lease.LeaseError, "another reservation"):
                    store.reserve("a", "other", "data", 10, 60, now=3)

    def test_invalid_values_fail_before_writing(self):
        with tempfile.TemporaryDirectory() as folder:
            with resource_lease.LeaseStore(Path(folder) / "leases.db") as store:
                with self.assertRaises(resource_lease.LeaseError):
                    store.reserve("", "owner", "data", 10, 60)
                with self.assertRaises(resource_lease.LeaseError):
                    store.reserve("a", "owner", "data", 0, 60)
                self.assertEqual(store.active_summary()["total_count"], 0)

    def test_same_identity_can_resize_without_bypassing_capacity(self):
        with tempfile.TemporaryDirectory() as folder:
            with resource_lease.LeaseStore(Path(folder) / "leases.db") as store:
                store.reserve("a", "brush", "data", 80, 60, site="mteam",
                              purpose="ordinary", capacity_bytes=100, now=1)
                store.reserve("a", "brush", "data", 40, 60, site="mteam",
                              purpose="ordinary", capacity_bytes=100, now=2)
                self.assertEqual(store.active_summary(now=2)["total_bytes"], 40)
                with self.assertRaises(resource_lease.CapacityError):
                    store.resize("a", 101, capacity_bytes=100, now=3)
                self.assertEqual(store.active(now=3)[0]["bytes"], 40)

    def test_conflicting_identity_cannot_resize_existing_lease(self):
        with tempfile.TemporaryDirectory() as folder:
            with resource_lease.LeaseStore(Path(folder) / "leases.db") as store:
                store.reserve("a", "brush", "data", 10, 60, site="mteam",
                              purpose="ordinary", now=1)
                with self.assertRaises(resource_lease.LeaseError):
                    store.reserve("a", "iyuu", "data", 10, 60, site="mteam",
                                  purpose="ordinary", now=2)

