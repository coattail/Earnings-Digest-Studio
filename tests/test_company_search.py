import csv
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

from app.services import company_search as directory
from app.services.company_search import (
    CompanySearchError,
    refresh_company_directory,
    resolve_company,
    search_companies,
)


class CompanySearchTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Results are independent of any refreshed runtime directory.
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.cache = Path(temporary.name) / "sec_companies.csv"
        mocked = patch.object(directory, "_SEC_CACHE", cls.cache)
        mocked.start()
        cls.addClassCleanup(mocked.stop)
        directory._directory.cache_clear()
        cls.addClassCleanup(directory._directory.cache_clear)

    def test_preserves_local_report_configuration(self):
        for text in ("英伟达", "ＮＶＤＡ", "NVIDIA Corp.", "NASDAQ:NVDA", "CIK:1045810"):
            result = resolve_company(text)
            self.assertEqual(result["id"], "nvidia")
            self.assertEqual(result["cik"], "0001045810")
            self.assertIn("segment_order", result)
        self.assertEqual(resolve_company("Microsoft Corporation")["id"], "microsoft")
        self.assertEqual(resolve_company("三星")["market"], "KRX")

    def test_exact_us_code_name_and_alias(self):
        for text in ("Netflix, Inc.", "nflx", "$NFLX", "NFLX.US", "奈飞", "网飞", "0001065280"):
            self.assertEqual(resolve_company(text)["id"], "sec-0001065280")
        self.assertEqual(resolve_company("Google")["id"], resolve_company("GOOG")["id"])
        self.assertEqual(resolve_company("BRK-B")["id"], resolve_company("BRK.A")["id"])
        self.assertEqual(resolve_company("Walt Disney")["ticker"], "DIS")
        self.assertEqual(resolve_company("Advanced Micro Devices")["ticker"], "AMD")

    def test_asian_codes_names_and_markets(self):
        for expected, market, names in (
            ("0700.HK", "HKEX", ("腾讯", "騰訊控股", "Tencent", "700.HK", "HKEX:700", "00700", "0700")),
            ("1810.HK", "HKEX", ("小米", "小米集团", "Xiaomi")),
            ("3690.HK", "HKEX", ("美团", "Meituan")),
            ("600519.SS", "SHA", ("茅台", "贵州茅台", "600519.SH", "600519", "SH600519", "Kweichow Moutai")),
            ("000001.SZ", "SHE", ("平安银行", "000001", "SHE:000001", "平安银行股份有限公司")),
            ("300750.SZ", "SHE", ("宁德时代", "CATL", "SZ300750")),
            ("920000.BJ", "BSE", ("安徽凤凰", "920000", "BJ920000")),
        ):
            for name in names:
                with self.subTest(name=name):
                    result = resolve_company(name)
                    self.assertEqual(
                        (result["ticker"], result["market"], result["cik"]), (expected, market, "")
                    )
                    self.assertEqual(resolve_company(result["id"]), result)

    def test_cross_listings_and_selection(self):
        self.assertEqual(resolve_company("阿里巴巴")["ticker"], "BABA")
        self.assertEqual(resolve_company("9988.HK")["ticker"], "9988.HK")
        self.assertEqual(resolve_company("中国平安")["ticker"], "601318.SS")
        self.assertEqual(resolve_company("2318.HK")["ticker"], "2318.HK")
        options = search_companies("阿里巴巴")
        self.assertEqual([o["ticker"] for o in options[:2]], ["BABA", "9988.HK"])
        self.assertEqual(resolve_company(options[1]["id"])["ticker"], "9988.HK")
        options[0]["name"] = "changed"
        self.assertEqual(resolve_company("BABA")["name"], "阿里巴巴")

    def test_no_silent_guessing_or_network_for_a_query(self):
        with patch.object(httpx, "get") as request:
            for query, expected in [("超微", {"SMCI", "AMD"}), ("平安", {"000001.SZ", "601318.SS"})]:
                with self.assertRaises(CompanySearchError) as error:
                    resolve_company(query)
                self.assertEqual(error.exception.code, "company_ambiguous")
                self.assertTrue(expected.issubset(error.exception.suggestions))
            for query in ("", "Nvidi", "AAPL-B", "999999.SZ", "600519.SZ", "根本不存在的企业", "A" * 300):
                with self.subTest(query=query):
                    with self.assertRaises(CompanySearchError):
                        resolve_company(query)
            self.assertEqual(search_companies("Nvidi", limit=1)[0]["ticker"], "NVDA")
            self.assertEqual(search_companies(""), [])
            self.assertEqual(search_companies("NVDA", limit=0), [])
            request.assert_not_called()

    def test_snapshot_consistency(self):
        rows = directory._sec_rows()
        self.assertTrue(directory._valid_sec(rows))
        tickers = {row["ticker"]: row["cik"] for row in rows}
        with (directory._DATA / "company_aliases.csv").open(encoding="utf-8") as source:
            for alias in csv.DictReader(source):
                self.assertEqual(tickers[alias["ticker"]], alias["cik"])
        index = directory._directory()
        self.assertGreater(len(index.records), 15000)
        for key, row in index.records.items():
            self.assertEqual(resolve_company(key)["id"], key)
            self.assertEqual(resolve_company(row["ticker"])["id"], key)

    def test_refresh_respects_offline_mode_and_keeps_cache_on_bad_response(self):
        with (
            patch.dict(os.environ, {"EARNINGS_DIGEST_DISABLE_SOURCE_FETCH": "1"}),
            patch.object(httpx, "get") as request,
        ):
            with self.assertRaises(CompanySearchError) as error:
                refresh_company_directory()
            self.assertEqual(error.exception.code, "directory_offline")
            request.assert_not_called()
        self.cache.write_text("invalid", encoding="utf-8")
        self.addCleanup(self.cache.unlink, missing_ok=True)
        with (
            patch.dict(os.environ, {"EARNINGS_DIGEST_DISABLE_SOURCE_FETCH": "0"}),
            patch.object(httpx, "get") as request,
        ):
            request.return_value.json.return_value = {"0": {"ticker": "AB", "cik_str": 1, "title": "Example"}}
            with self.assertRaises(CompanySearchError):
                refresh_company_directory()
        self.assertEqual(self.cache.read_text(encoding="utf-8"), "invalid")
        self.assertTrue(directory._valid_sec(directory._sec_rows()))

    def test_refresh_installs_valid_snapshot_and_uses_configured_agent(self):
        data = {
            str(i): {"ticker": row["ticker"], "cik_str": int(row["cik"]), "title": row["title"]}
            for i, row in enumerate(directory._sec_rows())
        }
        self.addCleanup(self.cache.unlink, missing_ok=True)
        with (
            patch.dict(
                os.environ,
                {
                    "EARNINGS_DIGEST_DISABLE_SOURCE_FETCH": "0",
                    "EARNINGS_DIGEST_SEC_USER_AGENT": "Studio reports@example.org",
                },
            ),
            patch.object(httpx, "get") as request,
        ):
            request.return_value.json.return_value = data
            self.assertEqual(refresh_company_directory(), len(data))
            self.assertEqual(request.call_args.kwargs["headers"]["User-Agent"], "Studio reports@example.org")
        self.assertEqual(len(directory._sec_rows()), len(data))
        self.assertEqual(list(self.cache.parent.iterdir()), [self.cache])
