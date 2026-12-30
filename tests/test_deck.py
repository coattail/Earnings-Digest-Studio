import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from bs4 import BeautifulSoup

from app.services import deck, deck_data
from app.services.deck_data import TEMPLATE, load_series, parse_csv, quarter
from app.services.pdf_export import build_pdf_export_html


class DeckTest(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        for change in [
            patch.object(deck_data, "CACHE_DIR", Path(root.name)),
            patch.dict(os.environ, EARNINGS_DIGEST_DISABLE_SOURCE_FETCH="1"),
        ]:
            change.start()
            self.addCleanup(change.stop)

    def test_quarter_boundaries(self):
        for q in ("2025Q4", "Q4 2025", "2025 年第四季度", "2025年第4季度"):
            self.assertEqual(quarter(q), "2025Q4")
        self.assertEqual(deck.shift("2025Q1", -1), "2024Q4")
        self.assertEqual(deck.shift("2025Q1", -4), "2024Q1")
        for q in ["25Q4", "2025Q5", "", "Q0 2025", "2025"]:
            with self.assertRaises(ValueError):
                quarter(q)

    def test_snapshot_only_reads_selected_period(self):
        s = load_series("苹果", "2025Q4")
        self.assertEqual(s["state"], "内置快照")
        self.assertTrue(all(row["period"] <= "2025Q4" for row in s["rows"]))
        m = deck.build_model(s)
        self.assertEqual(m["fiscal"], "FY2026 Q1")
        self.assertEqual(m["cur"]["revenue"], 143756000000)
        self.assertEqual(m["cur"]["ttm_revenue"], 435617000000)
        self.assertEqual(m["cur"]["fcf"], 51552000000)
        self.assertNotIn("管理层展望", [p["chapter"] for p in m["pages"]])

    def test_nvda_derived_values_and_real_links(self):
        m = deck.build_model(load_series("NVDA", "2025Q4"))
        self.assertEqual(m["cur"]["revenue"], 68127000000)
        self.assertEqual(m["cur"]["net_income"], 42960000000)
        self.assertAlmostEqual(m["cur"]["revenue_yoy"], 73.214512725)
        self.assertEqual(m["cur"]["fcf"], 34904000000)
        self.assertEqual(m["cur"]["eps"], 1.76)
        self.assertEqual(m["cur"]["end"], "2026-01-25")
        self.assertEqual(sum(m["cur"]["segments"].values()), m["cur"]["revenue"])
        self.assertEqual(len(m["pages"]), 18)
        html = deck.render(m)
        soup = BeautifulSoup(html, "html.parser")
        self.assertEqual(len(soup.select("section.page")), 18)
        self.assertNotIn("Namespace", soup.get_text())
        self.assertEqual(len(soup.select("a[href^='https://www.sec.gov/Archives']")), 2)
        self.assertIn("pdf-export-full", build_pdf_export_html(html))
        self.assertNotIn("fast-overrides", build_pdf_export_html(html))

    def test_historical_filings_preserve_every_source_across_pages(self):
        series = load_series("NVDA", "2021Q4")
        model = deck.build_model(series, 16)
        soup = BeautifulSoup(deck.render(model), "html.parser")
        self.assertEqual(len(soup.select(".sources-list.dense a")), 7)
        filings = [f"0001045810-21-{n:06d}" for n in range(15)]
        series["rows"][-1]["sources"] = {"revenue": filings}
        soup = BeautifulSoup(deck.render(deck.build_model(series)), "html.parser")
        sections = soup.select(".sources-list")
        self.assertGreater(len(sections), 1)
        self.assertTrue(all(len(s.select("a")) <= 8 for s in sections))
        notes = [s.get_text() for s in soup.select(".sources-list small")]
        self.assertTrue(set(filings).issubset(notes))
        self.assertEqual([int(s.get_text()) for s in soup.select(".sources-list span")],
                         list(range(1, len(notes) + 1)))

    def test_sparse_data_is_not_synthesized(self):
        body = "period,currency,revenue,net_income,capex,operating_cash_flow\n2024Q4,CNY,90,-4,7,9\n2025Q2,CNY,101,12,7,\n2025Q4,CNY,110,-7,6,2".encode()
        m = deck.build_model(load_series("新公司", "2025Q4", content=body))
        self.assertEqual(m["count"], 3)
        self.assertEqual(m["cur"]["fcf"], -4)
        self.assertIsNone(m["cur"]["conversion"])
        self.assertNotIn("ttm_revenue", m["cur"])
        self.assertIsNone(m["cur"]["revenue_qoq"])
        self.assertIn("亏损扩大", deck.render(m))
        self.assertNotIn("管理层展望", deck.render(m))
        self.assertNotIn("SEC Companyfacts", deck.render(m))

    def test_csv_is_local_and_escaped(self):
        with patch.object(deck_data, "_fetch", side_effect=AssertionError("unexpected network")):
            m = deck.build_model(
                load_series("<script>alert(0)</script>", "2025Q4", content=TEMPLATE.encode("utf-8-sig"))
            )
            html = deck.render(m)
        self.assertNotIn("<script>alert", html)
        self.assertIn("&lt;script&gt;", html)
        self.assertEqual(m["cur"]["ttm_revenue"], 433000000)
        self.assertEqual(m["cur"]["currency"], "CNY")
        self.assertIn("用户导入", html)

    def test_csv_invalid_inputs(self):
        for value in [
            "2025Q4,CNY,10,1\n2025Q4,CNY,10,1",
            "2025Q4,CNY,10,1\n2025Q1,USD,10,1",
            "2025Q4,EUR,1,NaN",
            "2025Q4,EUR,1,=5+2",
            "2025Q4,EUR,1,inf",
            "2025Q4,CNY,,0",
            "2025Q5,CNY,1,2",
            "2025Q4,R,1,0",
        ]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse_csv(("period,currency,revenue,net_income\n" + value).encode())
        with self.assertRaises(ValueError):
            parse_csv(
                b"period,currency,revenue,net_income,assets,liabilities,equity\n2025Q2,USD,1,2,20,30,50"
            )
        with self.assertRaises(ValueError):
            load_series("测试公司", "2026Q1", content=TEMPLATE.encode())

    def test_banks_do_not_treat_deposits_as_free_cash_flow(self):
        m = deck.build_model(load_series("示例银行", "2025Q4", content=TEMPLATE.encode()))
        self.assertIsNone(m["cur"]["fcf"])
        self.assertNotIn("资本投入", [p["chapter"] for p in m["pages"]])
        self.assertNotIn("现金转化", [p["chapter"] for p in m["pages"]])

    def test_unknown_quarter_is_not_replaced(self):
        with self.assertRaisesRegex(ValueError, "2099Q4"):
            load_series("微软", "2099Q4")

    def test_all_bundled_companies_and_windows(self):
        for ticker in ("MSFT", "NVDA", "AVGO", "META", "GOOGL", "AAPL", "TSLA", "AMZN"):
            data = load_series(ticker, "2025Q4")
            for n in (8, 12, 16):
                with self.subTest(ticker=ticker, window=n):
                    m = deck.build_model(data, n)
                    self.assertEqual(m["count"], n)
                    self.assertGreaterEqual(len(m["pages"]), 12)
                    html = deck.render(m)
                    self.assertNotIn("None%", html)
                    self.assertNotIn("NaN", html)
                    self.assertNotIn("undefined", html)


if __name__ == "__main__":
    unittest.main()
