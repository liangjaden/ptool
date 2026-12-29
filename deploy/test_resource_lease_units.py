import unittest
from pathlib import Path


class ResourceLeaseUnits(unittest.TestCase):
    def test_writer_units_use_condition_gate(self):
        root = Path(__file__).parent
        units = sorted(root.glob("resource-lease-*.conf"))
        self.assertGreaterEqual(len(units), 6)
        for path in units:
            text = path.read_text()
            self.assertNotIn("ExecStartPre=", text, path.name)
            self.assertEqual(text.count("ExecCondition="), 1, path.name)
            self.assertIn("resource_admission.py reserve", text, path.name)
