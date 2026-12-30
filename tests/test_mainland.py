"""Offline checks against disclosed quarterly data and intentionally sparse inputs."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

from app.services import deck_data
from app.services.mainland import fetch_mainland, mainland_url


def statement(ticker, end, **fields):
    return dict(
        SECUCODE=ticker,
        SECURITY_CODE=ticker[:6],
        REPORT_TYPE_CODE="001",
        REPORT_DATE=end + " 00:00:00",
        ORG_CODE="issuer-1",
        **fields,
    )


def earnings(ticker, end, revenue, profit, **fields):
    return statement(ticker, end, TOTAL_OPERATE_INCOME=revenue, PARENT_NETPROFIT=profit, **fields)


def source(income, cash=(), balance=()):
    def fetch(url):
        params = parse_qs(urlparse(url).query)
        table = params["reportName"][0].split("_")[-1]
        data = {"INCOME": income, "CASHFLOW": cash, "BALANCE": balance}[table]
        if data is None:
            raise OSError("optional table offline")
        return json.dumps(dict(success=True, result=dict(data=data)))

    return fetch


class MainlandTest(unittest.TestCase):
    def test_weida_beijing_quarters_match_annual_report(self):
        # 纬达光电 2025 年年度报告，第三节「2025 年分季度主要财务数据」
        code = "920001.BJ"
        income = [
            earnings(code, "2025-12-31", 212838536.28, -19607358.15, OPERATE_COST=186029685.36),
            earnings(code, "2025-09-30", 157432174.77, 9179011.40, OPERATE_COST=118140342.81),
            earnings(code, "2025-03-31", 43767361.11, 6099316.16),
            earnings(code, "2025-06-30", 101375668.88, 9477177.06),
        ]
        cash = [
            statement(code, "2025-09-30", NETCASH_OPERATE=8915962.66, CONSTRUCT_LONG_ASSET=94254673.49),
            statement(code, "2025-12-31", NETCASH_OPERATE=6998800.24, CONSTRUCT_LONG_ASSET=99921744.95),
        ]
        balance = [
            statement(code, "2025-09-30", TOTAL_ASSETS=848764423.56),
            statement(
                code,
                "2025-12-31",
                TOTAL_ASSETS=807179733.18,
                TOTAL_LIABILITIES=92557376.38,
                TOTAL_EQUITY=714622356.8,
                MONETARYFUNDS=90169232.72,
            ),
        ]
        rows, url = fetch_mainland({"ticker": code}, source(income, cash, balance))
        self.assertEqual(parse_qs(urlparse(url).query)["filter"], ['(SECURITY_CODE="920001")'])
        self.assertEqual([r["revenue"] for r in rows], [43767361.11, 57608307.77, 56056505.89, 55406361.51])
        self.assertEqual([r["net_income"] for r in rows], [6099316.16, 3377860.90, -298165.66, -28786369.55])
        last = rows[-1]
        self.assertEqual(last["currency"], "CNY")
        self.assertEqual(last["start"], "2025-10-01")
        self.assertEqual(last["end"], "2025-12-31")
        self.assertEqual(last["gross_profit"], -12482981.04)
        self.assertEqual(last["operating_cash_flow"], -1917162.42)
        self.assertEqual(last["capex"], 5667071.46)
        self.assertEqual(last["assets"], 807179733.18)
        self.assertEqual(last["monetary_funds"], 90169232.72)
        self.assertNotIn("cash", last)
        self.assertIn("operating_cash_flow", last["derived"])
        self.assertNotIn("assets", last["derived"])
        self.assertIn("FN_CASHFLOW", last["cash_flow_url"])
        self.assertIn("FN_BALANCE", last["balance_sheet_url"])

    def test_moutai_shanghai_consolidated_total_revenue(self):
        # 贵州茅台 2025 年年度报告及第三季度报告，合并利润表「营业总收入」
        code = "600519.SH"
        income = [
            earnings(
                code,
                "2025-09-30",
                130903889634.88,
                64626746712.18,
                OPERATE_COST=11183972073.77,
                INTEREST_NI=2314175804.16,
            ),
            earnings(
                code,
                "2025-12-31",
                172054171890.91,
                82320067101.68,
                OPERATE_COST=14892277570.91,
                INTEREST_NI=3040293417,
            ),
        ]
        rows, url = fetch_mainland({"ticker": "600519.SS"}, source(income, cash=None))
        self.assertEqual(mainland_url({"ticker": "600519.SS"}), url)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["period"], "2025Q4")
        self.assertEqual(rows[0]["revenue"], 41150282256.03)
        self.assertEqual(rows[0]["net_income"], 17693320389.50)
        # Includes interest income alongside industrial sales.
        self.assertNotIn("gross_profit", rows[0])
        self.assertNotIn("cash_flow_url", rows[0])

    def test_leading_zeroes_and_missing_baselines(self):
        code = "000001.SZ"
        income = [
            earnings(code, "2024-09-30", 300, 30),
            earnings(code, "2024-12-31", 400, 45),
            earnings(code, "2025-03-31", 110, 0),
            earnings(code, "2025-09-30", 350, 38),
            earnings(code, "2025-12-31", 480, 50),
        ]
        cash = [
            statement(code, "2025-03-31", NETCASH_OPERATE=-20, END_CCE=150),
            statement(code, "2025-12-31", NETCASH_OPERATE=700, END_CCE=320),
        ]
        balance = [statement(code, "2025-12-31", TOTAL_ASSETS=80, TOTAL_LIABILITIES=70, TOTAL_EQUITY=50)]
        rows, url = fetch_mainland({"ticker": code}, source(income, cash, balance))
        self.assertIn("000001", url)
        self.assertEqual([r["period"] for r in rows], ["2024Q4", "2025Q1", "2025Q4"])
        self.assertEqual(rows[1]["net_income"], 0)
        self.assertEqual(rows[1]["revenue"], 110)
        self.assertEqual(rows[1]["operating_cash_flow"], -20)
        self.assertEqual(rows[2]["revenue"], 130)
        self.assertEqual(rows[2]["cash"], 320)
        self.assertNotIn("operating_cash_flow", rows[2])
        self.assertNotIn("assets", rows[2])

    def test_ambiguous_rows_and_cross_issuer_data_are_omitted(self):
        code = "920001.BJ"
        income = [
            earnings("920001.SZ", "2024-03-31", 10, 2),
            earnings(code, "2024-04-30", 11, 3),
            earnings(code, "2024-06-30", "NaN", 8),
            earnings(code, "2024-09-30", 20, 9),
            earnings(code, "2024-09-30", 30, 8),
            earnings(code, "2024-12-31", 45, 11),
            earnings(code, "2025-03-31", 10, 2),
            {**earnings(code, "2025-06-30", 23, 8), "ORG_CODE": "issuer-2"},
        ]
        rows, _ = fetch_mainland({"ticker": code}, source(income))
        self.assertEqual([r["period"] for r in rows], ["2025Q1"])
        with self.assertRaises(ValueError):
            fetch_mainland({"ticker": "NVDA"}, source(income))
        with self.assertRaises(ValueError):
            fetch_mainland({"ticker": code}, lambda url: '{"success":false,"result":null}')

    def test_beijing_name_lookup_and_cache_reuse(self):
        company = "纬达光电"
        data = source([earnings("920001.BJ", "2025-03-31", 43767361.11, 6099316.16)])
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(deck_data, "CACHE_DIR", Path(directory)),
        ):
            with (
                patch.dict(os.environ, EARNINGS_DIGEST_DISABLE_SOURCE_FETCH="0"),
                patch.object(deck_data, "_fetch", side_effect=data) as fetch,
            ):
                series = deck_data.load_series(company, "2025Q1")
                self.assertEqual(fetch.call_count, 3)
                self.assertEqual(series["source"], "东方财富")
                self.assertEqual(series["company"]["ticker"], "920001.BJ")
            with (
                patch.dict(os.environ, EARNINGS_DIGEST_DISABLE_SOURCE_FETCH="1"),
                patch.object(deck_data, "_fetch", side_effect=AssertionError("offline")),
            ):
                cached = deck_data.load_series(company, "2025Q1")
                self.assertEqual(cached["rows"], series["rows"])
                self.assertEqual(cached["url"], series["url"])
