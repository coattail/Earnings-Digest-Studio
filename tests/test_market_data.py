"""Small synthetic tables exercise both visible and mobile date labels without live requests."""

import unittest
from unittest.mock import Mock

from app.services.market_data import enrich_market_rows, market_url, parse_tables

URL = "https://stockanalysis.com/quote/hkg/9988/financials/?p=quarterly"


def table(rows, fiscal="Q1 2026", end="Jun 30, 2025", heading="Revenue & Profits"):
    head = (
        f"<section><h2>{heading}</h2><table>"
        f"<tr><th>Fiscal Quarter</th><th>{fiscal}</th></tr>"
        f"<tr><th>Period Ending</th><th><span>Jun '25</span><span>{end}</span></th></tr>"
    )
    body = "".join(
        f'<tr><td><span class="row-label" id="{key}">{name}</span></td><td>{value}</td></tr>'
        for key, name, value in rows
    )
    return head + body + "</table></section>"


def page(tables, currency="CNY", security="HKG:9988", unit="millions"):
    return (
        f"<title>Example ({security}) Financials</title><p>Trading currency HKD</p>"
        f"<div>Financials in {unit} {currency}.</div>{tables}"
    )


CORE = [
    ("revenue", "Revenue", "1,000"),
    ("netinccmn", "Net Income", "30"),
    ("epsdil", "EPS", "0.15"),
    ("capex", "Capital Expenditures", "−20"),
    ("ncfo", "Operating Cash Flow", "-"),
]
BALANCE = [
    ("assets", "Total Assets", "1,200"),
    ("liabilities", "Liabilities", "400"),
    ("equity", "Equity", "800"),
    ("currentLiabilities", "Current Liabilities", "170"),
    ("cashneq", "Cash", "77.5"),
    ("investmentsc", "Short-Term Investments", "11"),
]
INCOME = [
    ("netinc", "Net Income", "32"),
    ("netinccmn", "Net Income to Common", "30"),
    ("rnd", "Research & Development", "35"),
    ("cor", "Cost of Revenue", "770"),
]


class MarketDataTests(unittest.TestCase):
    def test_routes(self):
        for market, ticker, route in [
            ("HKEX", "00700.HK", "quote/hkg/0700"),
            ("HKEX", "9988.HK", "quote/hkg/9988"),
            ("SHE", "300750.SZ", "quote/she/300750"),
            ("SHA", "600519.SS", "quote/sha/600519"),
            ("SEC", "BRK.B", "stocks/brk.b"),
            ("SEC", "BRK-B", "stocks/brk.b"),
            ("KRX", "SSNLF", "quote/krx/005930"),
        ]:
            with self.subTest(ticker=ticker):
                url = market_url({"market": market, "ticker": ticker})
                self.assertEqual(url, f"https://stockanalysis.com/{route}/financials/?p=quarterly")
        for market, ticker in [("BSE", "920000.BJ"), ("SHE", "600519.SS"), ("SEC", "../x")]:
            with self.assertRaises(ValueError):
                market_url({"market": market, "ticker": ticker})

    def test_scale_dates_and_missing_fields(self):
        (row,) = parse_tables(page(table(CORE)), URL)
        self.assertEqual((row["period"], row["fiscal_year"], row["fiscal_quarter"]), ("2025Q2", 2026, "Q1"))
        self.assertEqual(row["currency"], "CNY")
        self.assertEqual(row["revenue"], 1e9)
        self.assertEqual(row["eps"], 0.15)
        self.assertEqual(row["capex"], 20e6)
        self.assertNotIn("operating_cash_flow", row)
        (row,) = parse_tables(
            page(table(CORE, "Q4 2026", "Jan 25, 2026"), "USD", "BRK.B", "thousands"),
            market_url({"ticker": "BRK.B", "market": "SEC"}),
        )
        self.assertEqual(row["period"], "2025Q4")
        self.assertEqual(row["revenue"], 1e6)

    def test_midpoint_uses_preceding_quarter_end(self):
        rows = parse_tables(
            page(table(CORE, "Q2 2025", "Nov 16, 2025") + table(CORE, "Q1 2025", "Aug 10, 2025")), URL
        )
        self.assertEqual(rows[1]["start"], "2025-08-11")
        self.assertEqual(rows[1]["period"], "2025Q3")
        with self.assertRaises(ValueError):
            parse_tables(
                page(table(CORE, "Q1 2025", "Mar 31, 2025") + table(CORE, "Q2 2025", "Sep 30, 2025")), URL
            )

    def test_excludes_half_year_full_year_ttm_and_future(self):
        for fiscal in ("FY 2025", "H1 2025", "H2 2025", "TTM", "Q5 2025"):
            with self.subTest(fiscal=fiscal):
                self.assertEqual(parse_tables(page(table(CORE, fiscal)), URL), [])
        self.assertEqual(parse_tables(page(table(CORE).replace("Fiscal Quarter", "Fiscal Year")), URL), [])
        self.assertEqual(parse_tables(page(table(CORE, "Q1 2199", "Mar 31, 2199")), URL), [])
        self.assertEqual(parse_tables(page(table(CORE, end="Jun 31, 2025")), URL), [])
        self.assertEqual(parse_tables(page(table(CORE).replace("1,000", "1,23")), URL), [])

    def test_refuses_wrong_security_exchange_and_unit(self):
        for invalid in [
            page(table(CORE), security="HKG:0700"),
            page(table(CORE), security="TYO:9988"),
            page(table(CORE), unit="unknown"),
            page(table(CORE)) + " Financials in millions HKD.",
            page(table(CORE)) + '<link rel="canonical" href="/quote/hkg/1234/financials/">',
        ]:
            with self.assertRaises(ValueError):
                parse_tables(invalid, URL)

    def test_segments_must_reconcile_and_negatives_do_not_enter_the_donut(self):
        parts = [
            ("phones_revenue", "Smartphones", "600"),
            ("service_revenue", "Internet Services", "400"),
            ("revenue_total", "Revenue (Total)", "1000"),
        ]

        def parsed(items, heading="Revenue by Segment"):
            return parse_tables(page(table(CORE) + table(items, heading=heading)), URL)[0]

        self.assertEqual(parsed(parts)["segments"], {"智能手机": 600e6, "互联网服务": 400e6})
        self.assertNotIn("segments", parsed(parts, "Revenue by Geography"))
        self.assertNotIn("segments", parsed(parts + [("other", "Other", "10")]))
        bridge = parsed(parts + [("other", "Other", "10"), ("eliminations", "Eliminations", "-10")])
        self.assertNotIn("segments", bridge)
        self.assertEqual(bridge["segment_reconciliation"]["内部交易抵销"], -10e6)

    def test_enrichment_matches_end_fiscal_currency_and_security(self):
        rows = parse_tables(page(table(CORE)), URL)
        fetch = Mock(side_effect=[page(table(BALANCE)), page(table(INCOME))])
        (row,) = enrich_market_rows(rows, URL, fetch)
        self.assertNotIn("assets", rows[0])
        self.assertEqual(fetch.call_count, 2)
        self.assertEqual(
            [call.args[0] for call in fetch.call_args_list],
            [URL.replace("?", name + "/?") for name in ("balance-sheet", "income-statement")],
        )
        self.assertEqual(row["cash"], 77.5e6)
        self.assertEqual(row["short_investments"], 11e6)
        self.assertEqual(row["current_liabilities"], 170e6)
        self.assertEqual(row["research_development"], 35e6)
        self.assertEqual(row["net_income"], 30e6)
        self.assertEqual(row["equity"], 800e6)
        self.assertTrue(row["balance_sheet_url"].endswith("/balance-sheet/?p=quarterly"))
        self.assertTrue(row["income_statement_url"].endswith("/income-statement/?p=quarterly"))
        for bad in [
            page(table(BALANCE), currency="HKD"),
            page(table(BALANCE), security="HKG:0700"),
            page(table(BALANCE, fiscal="Q2 2026")),
            page(table(BALANCE, end="Jun 28, 2025")),
            page(table(BALANCE)).replace("1,200", "1,400"),
            page(table(BALANCE, fiscal="H1 2025")),
        ]:
            result = enrich_market_rows(rows, URL, Mock(side_effect=[bad, TimeoutError()]))
            self.assertEqual(result, rows)

    def test_optional_failure_does_not_block_second_request(self):
        rows = parse_tables(page(table(CORE)), URL)
        (enriched,) = enrich_market_rows(rows, URL, Mock(side_effect=[TimeoutError(), page(table(INCOME))]))
        self.assertNotIn("balance_sheet_url", enriched)
        self.assertEqual(enriched["cost_of_revenue"], 770e6)
        fetch = Mock()
        self.assertEqual(enrich_market_rows(rows, URL.replace("9988", "0700"), fetch), rows)
        self.assertEqual(enrich_market_rows([], URL, fetch), [])
        fetch.assert_not_called()
