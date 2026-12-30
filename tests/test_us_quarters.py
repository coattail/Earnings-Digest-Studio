"""Offline regression checks for Eastmoney US quarterly financial statements."""

import json
import unittest
from urllib.parse import parse_qs, urlparse

from app.services.us_quarters import fetch_us, us_url, us_urls


def items(values, ticker="NVDA", **overrides):
    row = dict(
        SECURITY_CODE=ticker, SECUCODE=ticker + ".O", SECURITY_NAME_ABBR="英伟达",
        ORG_CODE="10162193", ORG_TYPE="004", START_DATE="2025-10-27 00:00:00",
        REPORT_DATE="2026-01-25 00:00:00", REPORT="2026/Q4", REPORT_TYPE="单季报",
        CURRENCY_ABBR="USD",
    )
    row.update(overrides)
    return [dict(row, STD_ITEM_CODE=code, AMOUNT=amount) for code, amount in values.items()]


def source(company, income, cash=(), balance=()):
    return {
        url: json.dumps({"success": True, "result": {"data": fields}})
        for url, fields in zip(us_urls(company), (income, cash, balance))
    }.__getitem__


class USQuartersTest(unittest.TestCase):
    def test_nvidia_fiscal_year_end_matches_calendar_q4(self):
        company = {"ticker": "NVDA"}
        income = items({
            "004001999": 68127000000, "004015999": 42960000000, "004017004": 1.76,
            "004005999": 51093000000, "004007001": 5512000000,
        })
        cash = items({"003999": 36190000000, "005002": -1284000000, "007002": -3815000000})
        balance = items(
            {"004005999": 206803000000, "004011999": 49510000000, "004017999": 157293000000},
            REPORT="2026/FY", REPORT_TYPE="年报", START_DATE=None,
        )
        rows, url = fetch_us(company, source(company, income, cash, balance))
        self.assertEqual(url, us_url(company))
        self.assertIn('(REPORT_TYPE="单季报")', parse_qs(urlparse(url).query)["filter"][0])
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["period"], "2025Q4")
        self.assertEqual((row["fiscal_year"], row["fiscal_quarter"]), (2026, "Q4"))
        self.assertEqual(row["end"], "2026-01-25")
        self.assertEqual(row["issuer_name"], "英伟达")
        self.assertEqual(row["revenue"], 68127000000)
        self.assertEqual(row["net_income"], 42960000000)
        self.assertEqual(row["eps"], 1.76)
        self.assertEqual(row["operating_cash_flow"], 36190000000)
        self.assertEqual(row["capex"], 1284000000)
        self.assertEqual(row["buybacks"], 3815000000)
        self.assertEqual(row["assets"], 206803000000)
        self.assertEqual([url, row["cash_flow_url"], row["balance_sheet_url"]], us_urls(company))

    def test_bank_and_insurer_use_different_revenue_and_income_codes(self):
        for ticker, industry, amounts in [
            ("JPM", "001", {"001008999": 45798, "001015999": 13025, "001005999": 24995}),
            ("BRK-B", "002", {"002001999": 111442, "002011999": 19199}),
        ]:
            company = {"ticker": ticker}
            code = ticker.replace("-", "_")
            data = items(
                amounts, ticker=code, ORG_TYPE=industry, SECUCODE=code + ".N",
                REPORT="2025/Q4", START_DATE="2025-10-01", REPORT_DATE="2025-12-31",
            )
            rows, url = fetch_us(company, source(company, data))
            self.assertIn(f'(SECURITY_CODE="{code}")', parse_qs(urlparse(url).query)["filter"][0])
            self.assertEqual(rows[0]["revenue"], list(amounts.values())[0])
            self.assertEqual(rows[0]["net_income"], list(amounts.values())[1])
            if ticker == "JPM":
                self.assertEqual(rows[0]["net_interest_income"], 24995)

    def test_adr_preserves_currency_and_rejects_mismatched_optional_fields(self):
        company = {"ticker": "BABA"}
        info = dict(
            ticker="BABA", SECUCODE="BABA.N", REPORT="2026/Q3", CURRENCY_ABBR="CNY",
            START_DATE="2025-10-01", REPORT_DATE="2025-12-31", STD_REPORT_DATE="2026-09-30",
        )
        income = items({"004001999": 284843000000, "004015999": 16383000000}, **info)
        cash = items({"003999": 20}, **{**info, "CURRENCY_ABBR": "USD"})
        cash += items({"005002": -15}, **{**info, "START_DATE": "2025-10-02"})
        cash += items({"007002": -12}, **info, ORG_CODE="other")
        balance = items(
            {"004005999": 80, "004011999": 50, "004017999": 70},
            **{**info, "REPORT": "2026/Q9"},
        )
        rows, _ = fetch_us(company, source(company, income, cash, balance))
        self.assertEqual(rows[0]["currency"], "CNY")
        self.assertEqual(rows[0]["period"], "2025Q4")
        self.assertNotIn("cash_flow_url", rows[0])
        self.assertNotIn("balance_sheet_url", rows[0])

    def test_invalid_inputs_must_not_fabricate_quarters(self):
        company = {"ticker": "NVDA"}
        facts = {"004001999": 100, "004015999": -8}
        for bad in (
            items(facts, REPORT_TYPE="累计季报"),
            items(facts, START_DATE="2025-04-01"),
            items(facts, SECUCODE="NFLX.O"),
            items(facts, REPORT="2026/FY"),
            items(facts, REPORT_DATE="2099-03-31"),
            items({"004001999": "NaN", "004015999": 3}),
            items(facts) + items({"004015999": 2}),
        ):
            self.assertEqual(fetch_us(company, source(company, bad))[0], [])
        rows, _ = fetch_us(company, {us_url(company): json.dumps({"result": {"data": items(facts)}})}.__getitem__)
        self.assertEqual(rows[0]["net_income"], -8)
        self.assertNotIn("cash_flow_url", rows[0])
        with self.assertRaises(ValueError):
            us_urls({"ticker": 'NVDA")'})
        with self.assertRaises(ValueError):
            fetch_us(company, lambda url: '{"success":false,"result":null}')
