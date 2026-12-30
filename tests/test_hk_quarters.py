"""Offline checks for Hong Kong YTD, fiscal-year and currency handling."""

import json
import unittest
from urllib.parse import parse_qs, urlsplit

from app.services.hk_quarters import fetch_hk, hk_url, hk_urls

TENCENT = {"ticker": "0700.HK", "market": "HKEX"}


def item(end, quarter, code, amount, **kwargs):
    row = dict(
        SECUCODE="00700.HK", SECURITY_CODE="00700", ORG_CODE="10009066", ORG_TYPE="004",
        ACCOUNT_STANDARD="国际会计准则", CURRENCY_CODE="CNY", ORIG_FISCAL_YEAR="2025-12-31",
        REPORT_DATE=end + " 00:00:00", START_DATE="2025-01-01",
        DATE_TYPE_CODE=("003", "002", "004", "001")[quarter - 1], STD_ITEM_CODE=code, AMOUNT=amount,
    )
    return {**row, **kwargs}


def income(end, quarter, revenue, profit, **kwargs):
    return [
        item(end, quarter, "004001999", revenue, **kwargs),
        item(end, quarter, "004025002", profit, **kwargs),
    ]


def cash(end, quarter, amount, **kwargs):
    row = item(end, quarter, "003999", amount, CURRENCY_ABBR="CNY", **kwargs)
    row.pop("CURRENCY_CODE")
    return {"REPORT_DATE": row.pop("REPORT_DATE"), "VALUE_LIST": [row]}


def source(earnings, flows=(), balances=(), company=TENCENT):
    data = dict(zip(hk_urls(company), [earnings, flows, balances]))

    def fetch(url):
        if data[url] is None:
            raise OSError("optional source offline")
        return json.dumps(dict(success=True, result=dict(data=data[url])))

    return fetch


class HongKongTest(unittest.TestCase):
    def test_tencent_original_report_currency_and_ytd_flows(self):
        # Eastmoney's 2025 annual and nine-month statements in CNY.
        sept, dec = "2025-09-30", "2025-12-31"
        earnings = income(dec, 4, 751766000000, 224842000000) + income(sept, 3, 557395000000, 166582000000)
        flows = [cash(dec, 4, 303052000000), cash(sept, 3, 236577000000)]
        flows[0]["VALUE_LIST"].append(item(dec, 4, "007008", -78181000000, CURRENCY_ABBR="CNY"))
        balances = [
            item(dec, 4, "004009999", 2038986000000),
            item(dec, 4, "004025999", 797921000000),
            item(dec, 4, "004036999", 1241065000000),
            item(dec, 4, "004002010", 141041000000),
        ]
        rows, url = fetch_hk(TENCENT, source(earnings, flows, balances))
        self.assertEqual(url, hk_url({"ticker": "00700.HK"}))
        self.assertIn('(SECUCODE="00700.HK")', parse_qs(urlsplit(url).query)["filter"][0])
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual((row["period"], row["start"], row["end"]), ("2025Q4", "2025-10-01", dec))
        self.assertEqual(row["currency"], "CNY")
        self.assertEqual(row["revenue"], 194371000000)
        self.assertEqual(row["net_income"], 58260000000)
        self.assertEqual(row["operating_cash_flow"], 66475000000)
        self.assertEqual(row["assets"], 2038986000000)
        self.assertEqual(row["cash"], 141041000000)
        self.assertIn("operating_cash_flow", row["derived"])
        self.assertNotIn("cash", row["derived"])
        self.assertNotIn("buybacks", row)
        self.assertIn("APPFN_CASHFLOW", row["cash_flow_url"])
        self.assertIn("FN_BALANCE", row["balance_sheet_url"])

    def test_alibaba_fiscal_quarter_is_not_calendar_quarter(self):
        company = {"ticker": "9988.HK"}
        fiscal = dict(
            SECUCODE="09988.HK", SECURITY_CODE="09988", ORG_CODE="alibaba",
            START_DATE="2025-04-01", ORIG_FISCAL_YEAR="2026-03-31",
        )
        half = income("2025-09-30", 2, 495447000000, 61668000000, **fiscal)
        nine = income("2025-12-31", 3, 780290000000, 78051000000, **fiscal)
        rows, _ = fetch_hk(company, source(half + nine, None, None, company))
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual((row["period"], row["fiscal_year"], row["fiscal_quarter"]), ("2025Q4", 2026, "Q3"))
        self.assertEqual(row["revenue"], 284843000000)
        self.assertEqual(row["net_income"], 16383000000)
        self.assertNotIn("cash_flow_url", row)

    def test_bank_uses_operating_income_total_in_statement_currency(self):
        company = {"ticker": "0005.HK"}
        bank = dict(SECUCODE="00005.HK", SECURITY_CODE="00005", ORG_TYPE="001", CURRENCY_CODE="USD")
        earnings = [
            item("2025-03-31", 1, "001003999", 125, **bank),
            item("2025-03-31", 1, "001025002", 20, **bank),
            item("2025-03-31", 1, "001001999", 74, **bank),
            # An insurer's line with the same issuer is not a bank revenue field.
            item("2025-03-31", 1, "002003999", 330, **bank),
        ]
        rows, _ = fetch_hk(company, source(earnings, company=company))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["currency"], "USD")
        self.assertEqual(rows[0]["revenue"], 125)
        self.assertEqual(rows[0]["net_interest_income"], 74)
        self.assertEqual(rows[0]["net_income"], 20)

    def test_no_interpolation_or_mixing_currency_issuer_or_year(self):
        six = income("2025-06-30", 2, 220, 20)
        annual = income("2025-12-31", 4, 490, 45)
        for overrides in [
            dict(CURRENCY_CODE="HKD"), dict(CURRENCY_CODE=None), dict(START_DATE="2025-02-01"),
            dict(ORG_CODE="different"), dict(SECURITY_CODE="00001"), dict(SECUCODE="00001.HK"),
            dict(ACCOUNT_STANDARD="different"), dict(ORIG_FISCAL_YEAR="2026-12-31"),
            dict(ORG_TYPE="001"), dict(DATE_TYPE_CODE="002"),
        ]:
            with self.subTest(overrides=overrides):
                three = income("2025-03-31", 1, 100, 11, **overrides)
                rows, _ = fetch_hk(TENCENT, source(three + six + annual))
                self.assertFalse(any(r["period"] in {"2025Q2", "2025Q4"} for r in rows))
        self.assertEqual(fetch_hk(TENCENT, source(six + annual))[0], [])

    def test_ambiguity_invalid_amounts_and_balance_checks(self):
        end = "2025-03-31"
        good = income(end, 1, 100, -3)
        for malformed in (good + income(end, 1, 110, -3), income(end, 1, "NaN", 7), income(end, 1, 10, True)):
            self.assertEqual(fetch_hk(TENCENT, source(malformed))[0], [])
        balances = [item(end, 1, code, 10) for code in ("004009999", "004025999", "004036999")]
        rows, _ = fetch_hk(TENCENT, source(good * 2, [cash(end, 1, -15)], balances))
        self.assertEqual(rows[0]["net_income"], -3)
        self.assertEqual(rows[0]["operating_cash_flow"], -15)
        self.assertNotIn("assets", rows[0])
        self.assertEqual(rows[0]["derived"], [])
        with self.assertRaises(ValueError):
            fetch_hk({"ticker": "0700.SS"}, source(good))
        with self.assertRaises(ValueError):
            fetch_hk(TENCENT, lambda url: '{"success":false,"result":null}')
