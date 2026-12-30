import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.build_pages import ROOT, TICKERS


class PagesTest(unittest.TestCase):
    def test_public_catalog_uses_only_bundled_snapshots(self):
        with tempfile.TemporaryDirectory() as tmp:
            private = Path(tmp) / "private"
            cache = private / "cache/decks-v2/sec-0001045810.json"
            cache.parent.mkdir(parents=True)
            cache.write_text('[{"period":"2025Q4","revenue":100,"net_income":1,"currency":"USD"}]')
            site = Path(tmp) / "site"
            subprocess.run(
                [sys.executable, "-m", "scripts.build_pages", "--output", str(site)],
                cwd=ROOT,
                env=dict(os.environ, EARNINGS_DIGEST_DATA_DIR=str(private)),
                check=True,
            )
            self.assertTrue((site / "mark.svg").is_file())
            lookup = json.loads((site / "companies.json").read_text(encoding="utf-8"))
            codes = {ticker for ticker, _, _, _ in lookup}
            self.assertTrue({"NVDA", "NFLX", "0700.HK", "600519.SS"} <= codes)
            companies = json.loads((site / "manifest.json").read_text(encoding="utf-8"))["companies"]
            self.assertEqual([c["ticker"] for c in companies], list(TICKERS))
            for company in companies:
                reports = company["reports"]
                periods = [r["period"] for r in reports]
                self.assertEqual(len(reports), 8)
                self.assertEqual(periods, sorted(set(periods), reverse=True))
                self.assertIn("2025Q4", periods)
                for report in reports:
                    with self.subTest(ticker=company["ticker"], period=report["period"]):
                        url = f"reports/{company['ticker']}-{report['period']}.html"
                        self.assertEqual(report["url"], url)
                        html = (site / url).read_text(encoding="utf-8")
                        self.assertEqual(html.count('<section class="page '), report["pages"])
                        self.assertIn("SEC Companyfacts · 内置快照", html)
                        self.assertNotIn("/api/decks/", html)
                        self.assertEqual(len(report["revenue_history"]), 12)
                        self.assertEqual(report["revenue_history"][-1], report["revenue"])

            nvda = next(r for r in companies[0]["reports"] if r["period"] == "2025Q4")
            self.assertEqual(nvda["revenue"], 68127000000)
            self.assertAlmostEqual(nvda["net_income_yoy"], 94.46833552)
            self.assertEqual(nvda["fiscal"], "FY2026 Q4")


if __name__ == "__main__":
    unittest.main()
