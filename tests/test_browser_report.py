"""Exercise the exact two-step interface used by the Pages worker without networking."""

import json
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

from scripts import browser_report


class BrowserReportTest(unittest.TestCase):
    def test_resolve_and_validate_before_downloading(self):
        for query, code, host in (
            ("贵州茅台", "600519.SS", "datacenter-web.eastmoney.com"),
            ("00700.HK", "0700.HK", "datacenter.eastmoney.com"),
            ("nflx", "NFLX", "datacenter.eastmoney.com"),
        ):
            plan = json.loads(browser_report.plan(query, "2025Q1"))
            self.assertEqual(plan["ticker"], code)
            self.assertEqual(len(set(plan["urls"])), 3)
            self.assertEqual({urlsplit(url).hostname for url in plan["urls"]}, {host})
        for query, period in (("???", "2025Q4"), ("NVDA", "2025Q5"), ("005930.KS", "2025Q1")):
            result = json.loads(browser_report.plan(query, period))
            self.assertEqual(list(result), ["message"])

    def test_exact_period_even_when_later_data_is_available(self):
        plan = json.loads(browser_report.plan("600519", "2025Q1"))
        rows = [
            dict(
                SECUCODE="600519.SH", SECURITY_CODE="600519", ORG_CODE="issuer",
                REPORT_DATE=end, TOTAL_OPERATE_INCOME=revenue, PARENT_NETPROFIT=income,
            )
            for end, revenue, income in [("2025-03-31", 100, 20), ("2025-06-30", 350, 70)]
        ]
        # The optional cash and balance responses are intentionally missing.
        responses = json.dumps({plan["urls"][0]: json.dumps({"result": {"data": rows}})})
        report = json.loads(browser_report.generate("600519", "2025Q1", responses))
        self.assertEqual(report["end"], "2025-03-31")
        self.assertEqual(report["html"].count('<section class="page '), report["pages"])
        self.assertIn("营业总收入", report["html"])
        self.assertNotIn("2025-06-30", report["html"])
        self.assertNotIn("/api/decks/", report["html"])
        missing = json.loads(browser_report.generate("600519", "2025Q4", responses))
        self.assertEqual(list(missing), ["message"])
        self.assertIn("2025Q1、2025Q2", missing["message"])

    def test_sources_labels_and_currency_are_market_specific(self):
        for ticker, parser, source, currency in (
            ("0700.HK", "fetch_hk", "东方财富（港股）", "CNY"),
            ("NFLX", "fetch_us", "东方财富（美股）", "USD"),
        ):
            rows = [dict(
                period="2025Q1", currency=currency, end="2025-03-31",
                net_income=12345, revenue=67890, derived=[], notes=[],
            )]
            url = json.loads(browser_report.plan(ticker, "2025Q1"))["urls"][0]
            with patch.object(browser_report, parser, return_value=(rows, url)):
                report = browser_report.build_report(ticker, "2025Q1", {})
            self.assertEqual(report["currency"], currency)
            self.assertEqual(report["source"], source)
            self.assertIn(source + " · 利润表", report["html"])
            self.assertNotIn("营业总收入及归母净利润，人民币元", report["html"])
            self.assertNotIn("Stock Analysis", report["html"])

    def test_failure_messages_do_not_expose_raw_data_or_exceptions(self):
        url = json.loads(browser_report.plan("NFLX", "2025Q4"))["urls"][0]
        for content in (None, "internal upstream error", '{"result":null}'):
            error = json.loads(browser_report.generate("NFLX", "2025Q4", json.dumps({url: content})))
            self.assertEqual(list(error), ["message"])
            self.assertNotIn("internal upstream error", error["message"])
            self.assertNotIn("Traceback", error["message"])


if __name__ == "__main__":
    unittest.main()
