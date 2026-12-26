import datetime as dt
import unittest
from hdhome_ratio import analyze, CST, save_observation
from pathlib import Path
import tempfile


class RatioTest(unittest.TestCase):
    def test_projection(self):
        text = ("当前活动： 167 1 我的HR： 0 上传量： 已通过 下载量： 已通过 做种积分： 已通过 "
                "做种/下载时间比率 : 15.451 做种时间 : 1000天04:02:35 下载时间 : 64天17:28:40 "
                "考核信息 期限 2027-01-09 16:17 上传量 300GB 下载量 100GB 做种率 30")
        now = dt.datetime(2026, 12, 23, 10, tzinfo=CST)
        result = analyze(text, now)
        self.assertTrue(result["other_passed"])
        self.assertTrue(result["eta_goal"].startswith("2026-12-30"))
        self.assertGreater(result["projected_ratio"], 45)
        risk = analyze(text.replace("167 1", "167 10"), now)
        self.assertLess(risk["projected_ratio"], 17)
        self.assertIn("not_reachable", risk["eta_goal"])
        self.assertEqual(result["risk"], "on_track")
        self.assertEqual(result["max_average_downloads"], 2)
        self.assertEqual(risk["risk"], "deadline_risk")
        self.assertEqual(analyze(text.replace("167 1", "167 3"), now)["risk"], "buffer_risk")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "history.json"
            save_observation(result, path)
            flat = analyze(text, now+dt.timedelta(days=1))
            save_observation(flat, path)
            self.assertTrue(flat["trend_warning"])
        with self.assertRaises(ValueError):
            analyze(text.replace("15.451", "30"), now)
