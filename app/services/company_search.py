"""Offline company lookup. Partial matches are suggestions, never selections.

The SEC company_tickers.json snapshot was cached 2026-11-03. The A/H share
directory was assembled on 2026-12-30 from HKEX's ListOfSecurities (HKD
equities), SZSE report 1110, SSE's stock list and the 92xxxx code/name
pairs in guidebee/china-stock-data. Neither list implies financial coverage.
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import tempfile
import unicodedata
from collections import defaultdict
from functools import lru_cache
from pathlib import Path
from typing import Any

from ..config import CACHE_DIR
from .seed_data import COMPANY_REGISTRY

_DATA = Path(__file__).resolve().parents[1] / "data"
_SEC_URL = "https://www.sec.gov/files/company_tickers.json"
_SEC_CACHE = CACHE_DIR / "sec_companies.csv"
_MARKETS = {"HK": "HKEX", "SS": "SHA", "SZ": "SHE", "BJ": "BSE"}
# A US ADR and an ordinary share can share a name. Only use the preference
# below for those explicit cross-listings, never for unrelated issuers.
_US_ADRS = {
    "BABA",
    "JD",
    "BIDU",
    "NTES",
    "NIO",
    "XPEV",
    "LI",
    "BILI",
    "TME",
    "BZ",
    "KC",
    "TCOM",
    "HSBC",
    "YUMC",
    "ZTO",
    "BEKE",
    "EDU",
    "HTHT",
    "GDS",
    "MNSO",
    "ONC",
    "PONY",
    "HSAI",
    "WRD",
    "ATHM",
    "WB",
    "ZLAB",
    "QFIN",
    "LU",
    "TUYA",
    "NOAH",
    "ZH",
    "BZUN",
}
_TICKER = re.compile(r"[A-Z0-9][A-Z0-9.-]{0,15}")
_SUFFIX = re.compile(
    r"(?:\s+(?:inc|incorporated|corp|corporation|company|co|ltd|limited|plc|holdings?|group|nv|sa|ag))+$"
)


class CompanySearchError(ValueError):
    def __init__(self, message: str, code: str, suggestions: list[str] | None = None):
        super().__init__(message)
        self.code = code
        self.suggestions = suggestions or []


def _text(value: str) -> str:
    return unicodedata.normalize("NFKC", str(value or "")).strip().casefold()


def _words(value: str) -> str:
    return re.sub(r"[\W_]+", " ", _text(value).replace("&", " and ")).strip()


def _name_key(words: str) -> str:
    simple = re.sub(r"(?:股份)?有限公司$", "", words)
    return _SUFFIX.sub("", simple).replace(" ", "")


def _ticker_key(value: str) -> str:
    key = _text(value).upper().replace(" ", "")
    key = re.sub(r"^(?:US:|NYSE:|NASDAQ:|\$)|\.US$", "", key)
    hk = re.fullmatch(r"(?:(?:HK|HKEX|HKG)[:.-]?)?(\d{1,5})(?:\.HK)?", key)
    if hk and (len(key) >= 4 or not key.isdigit()):
        return str(int(hk[1])).zfill(4) + ".HK"
    mainland = re.fullmatch(r"(SHA?|SS|SHE|SZ|BJ|BSE)[:.-]?(\d{6})", key)
    if mainland:
        suffix = {"SHE": "SZ", "BSE": "BJ", "SHA": "SS"}.get(mainland[1], mainland[1])
        key = mainland[2] + "." + suffix
    if re.fullmatch(r"\d{6}\.SH", key):
        key = key[:-2] + "SS"
    if re.fullmatch(r"\d{6}", key):
        key += ".SS" if key[0] == "6" else ".BJ" if key.startswith("92") else ".SZ"
    return key.replace(".", "-")


def _read_csv(path: Path):
    with path.open(encoding="utf-8", newline="") as source:
        yield from csv.DictReader(source, strict=True)


def _valid_sec(rows: list[dict[str, str]]) -> bool:
    return (
        len(rows) >= 5000
        and len({row.get("ticker") for row in rows}) == len(rows)
        and all(
            re.fullmatch(r"[0-9]{10}", row.get("cik") or "")
            and int(row["cik"]) > 0
            and _TICKER.fullmatch(row.get("ticker") or "")
            and 0 < len((row.get("title") or "").strip()) <= 250
            for row in rows
        )
    )


def _sec_rows() -> list[dict[str, str]]:
    try:
        cached = list(_read_csv(_SEC_CACHE))
        if _valid_sec(cached):
            return cached
    except (OSError, csv.Error, UnicodeError):
        pass
    return list(_read_csv(_DATA / "sec_companies.csv"))


class _Directory:
    def __init__(self):
        self.records: dict[str, dict[str, str]] = {}
        self.codes: dict[str, str] = {}
        self.names: dict[str, list[str]] = defaultdict(list)
        by_cik = {}
        for key, company in COMPANY_REGISTRY.items():
            cik = company["official_source"].get("sec_cik", "")
            if cik:
                by_cik[cik] = key
            self.add(
                key, company["ticker"], company["name"], company["english_name"], "SEC" if cik else "KRX", cik
            )
        self.aliases("samsung", ["三星", "Samsung", "三星電子", "005930.KS"])
        aliases = {r["cik"]: r["aliases"].split("|") for r in _read_csv(_DATA / "company_aliases.csv")}
        for row in _sec_rows():
            cik, ticker, title = row["cik"], row["ticker"], row["title"]
            key = by_cik.setdefault(cik, "sec-" + cik)
            # Share classes and preferred stock can point to the same issuer.
            if key not in self.records:
                name = aliases[cik][0] if cik in aliases else title
                self.add(key, ticker, name, title, "SEC", cik)
            else:
                self.codes[_ticker_key(ticker)] = key
                self.aliases(key, [title])
                self.aliases(key, [ticker], shorten=False)
            self.aliases(key, aliases.get(cik, []))
        for row in _read_csv(_DATA / "china_companies.csv"):
            ticker = row["ticker"]
            code, suffix = ticker.split(".")
            market = _MARKETS[suffix]
            key = market.lower() + "-" + code
            self.add(key, ticker, row["name"], row["english_name"], market, "")
            self.aliases(key, row["aliases"].split("|"))
        self.ciks = by_cik

    def add(self, key, ticker, name, english_name, market, cik):
        self.records[key] = dict(
            id=key, ticker=ticker, name=name, english_name=english_name, market=market, cik=cik
        )
        self.codes[_ticker_key(ticker)] = key
        self.aliases(key, [name, english_name])
        self.aliases(key, [ticker], shorten=False)

    def aliases(self, key, names, *, shorten=True):
        for alias in names:
            if not alias:
                continue
            words = _words(alias)
            terms = [words.replace(" ", "")]
            if shorten:
                # Remove filing annotations only on names from the directory.
                # An invalid user-supplied ticker like AAPL-B must not become AAPL.
                if "/" in alias:
                    words = _words(re.sub(r"\s*/(?:[A-Z]{2,3}/?)?$", "", alias))
                if key.startswith("hkex-") and "-" in alias:
                    words = _words(re.sub(r"-(?:SW|W|S|B|U|WD|SB|P)$", "", alias))
                terms.append(_name_key(words))
            for term in terms:
                if term and key not in self.names[term]:
                    self.names[term].append(key)

    def lookup(self, query):
        raw = _text(query)
        if raw in self.records:
            return [raw]
        cik = re.fullmatch(r"(?:cik[: ]?|sec-)([0-9]{1,10})|([0-9]{10})", raw)
        if cik:
            key = self.ciks.get((cik[1] or cik[2]).zfill(10))
            return [key] if key else []
        key = self.codes.get(_ticker_key(raw))
        if key:
            return [key]
        words = _words(raw)
        matches = self.names.get(words.replace(" ", ""))
        if not matches:
            matches = self.names.get(_name_key(words), [])
        return sorted(matches, key=self.priority)

    def priority(self, key):
        item = self.records[key]
        if item["ticker"] in _US_ADRS:
            return 0
        if item["market"] in ("SHE", "SHA", "BSE"):
            return 1
        return 2 if item["market"] == "HKEX" else 3

    def ambiguous(self, keys):
        if len(keys) < 2:
            return False
        first, second = self.priority(keys[0]), self.priority(keys[1])
        if first == second:
            return True
        if first == 0:
            return any(self.records[k]["market"] == "SEC" for k in keys[1:])
        if first != 1 or any(self.priority(k) != 2 for k in keys[1:]):
            return True
        # Prefer an A share only when the Chinese trading names agree.
        names = {re.sub(r"(?:股份|-[A-Z]+)$", "", self.records[k]["name"]) for k in keys}
        return len(names) > 1


@lru_cache(maxsize=1)
def _directory() -> _Directory:
    return _Directory()


def search_companies(query: str, limit: int = 8) -> list[dict[str, str]]:
    """Return concise serializable options, ordered by exact match then prefix."""
    if not query or len(query) > 200 or limit <= 0:
        return []
    term = _words(query).replace(" ", "")
    if not term:
        return []
    index = _directory()
    limit = min(int(limit), 50)
    results = dict.fromkeys(index.lookup(query))
    for matches in (str.startswith, str.__contains__):
        for alias, keys in index.names.items():
            if len(results) >= limit:
                break
            if matches(alias, term):
                results.update(dict.fromkeys(keys))
    return [index.records[key].copy() for key in list(results)[:limit]]


def resolve_company(query: str) -> dict[str, Any]:
    """Resolve only a stable ID, code or known exact name. Never guess by similarity."""
    if not query or not query.strip():
        raise CompanySearchError("请输入公司名称或股票代码。", "company_reference_empty")
    if len(query) > 200:
        raise CompanySearchError("公司名称过长，请改用股票代码。", "company_reference_invalid")
    index = _directory()
    keys = index.lookup(query)
    if not keys:
        suggestions = [item["ticker"] for item in search_companies(query, 5)]
        raise CompanySearchError(
            "没有精确匹配的公司，请选择候选项或输入股票代码。", "company_not_resolved", suggestions
        )
    if index.ambiguous(keys):
        raise CompanySearchError(
            "名称对应多家公司，请指定股票代码。",
            "company_ambiguous",
            [index.records[k]["ticker"] for k in keys],
        )
    key = keys[0]
    return {**COMPANY_REGISTRY.get(key, {}), **index.records[key]}


def refresh_company_directory() -> int:
    """Refresh only on explicit request. Validate and replace the cache atomically."""
    import httpx

    if os.getenv("EARNINGS_DIGEST_DISABLE_SOURCE_FETCH", "").lower() in {"1", "true", "on", "yes"}:
        raise CompanySearchError("已禁用网络，当前使用本地名录。", "directory_offline")
    agent = os.getenv("EARNINGS_DIGEST_SEC_USER_AGENT") or (
        "EarningsDigestStudio/1.0 (https://github.com/coattail/Earnings-Digest-Studio)"
    )
    try:
        response = httpx.get(_SEC_URL, headers={"User-Agent": agent}, timeout=20)
        response.raise_for_status()
        rows = [
            {"cik": str(row["cik_str"]).zfill(10), "ticker": row["ticker"], "title": row["title"]}
            for row in response.json().values()
        ]
        if not _valid_sec(rows):
            raise ValueError("invalid SEC directory")
    except (httpx.HTTPError, AttributeError, KeyError, TypeError, ValueError) as error:
        raise CompanySearchError("SEC 名录更新失败，保留原有名录。", "directory_refresh_failed") from error
    _SEC_CACHE.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        "w", encoding="utf-8", newline="", delete=False, dir=_SEC_CACHE.parent
    ) as temp:
        path = Path(temp.name)
        writer = csv.DictWriter(temp, fieldnames=("cik", "ticker", "title"), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    try:
        path.replace(_SEC_CACHE)
    finally:
        path.unlink(missing_ok=True)
    _directory.cache_clear()
    return len(rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="更新 SEC 公司搜索名录")
    parser.add_argument("--refresh", action="store_true", required=True)
    parser.parse_args()
    try:
        print(f"已更新 {refresh_company_directory()} 条 SEC 股票代码。")
    except (CompanySearchError, OSError) as exc:
        parser.exit(1, f"{exc}\n")
