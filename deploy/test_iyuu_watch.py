import importlib.util
import pathlib
import sys
import types
import unittest


spec = importlib.util.spec_from_file_location(
    "iyuu_watch", pathlib.Path(__file__).with_name("iyuu-watch.py"))
iyuu_watch = importlib.util.module_from_spec(spec)
with unittest.mock.patch.dict(sys.modules, {"requests": types.ModuleType("requests")}):
    spec.loader.exec_module(iyuu_watch)


class WatchTest(unittest.TestCase):
    def test_summary_parses_compact_tag_csv(self):
        report = iyuu_watch.summarize([{
            "state": "stalledUP",
            "tags": "site:hh,_xseed_pending",
            "tracker": "ok",
            "size": 2**30,
            "downloaded": 0,
            "uploaded": 7,
        }])
        self.assertEqual(report["pending"], 1)
        self.assertEqual(report["sites"], {"hh": 1})

