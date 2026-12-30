from __future__ import annotations

import csv
import gzip
import json
import os
import re
from difflib import SequenceMatcher
from functools import lru_cache
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import httpx

from ..config import CACHE_DIR, NVIDIA_SEGMENT_HISTORY_PATH, TECH_ANALYSIS_DATA_PATH, ensure_directories
from .market_data import market_url, parse_tables
from .quarter_facts import extract_quarters
from .seed_data import COMPANY_REGISTRY, LATEST_REPORTED_NATURAL_QUARTER_BY_COMPANY, QUARTER_FIXTURES


REQUEST_HEADERS = {
    "user-agent": "EarningsDigestStudio/0.1 (+local-user)",
    "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "accept-language": "en-US,en;q=0.9",
    "cache-control": "no-cache",
}

SEC_COMPANYFACTS_DIR = CACHE_DIR / "sec-companyfacts"
RECENT_COMPANYFACTS_TTL_SECONDS = 12 * 60 * 60
HISTORICAL_COMPANYFACTS_TTL_SECONDS = 30 * 24 * 60 * 60
DISABLE_SOURCE_FETCH_ENV = "EARNINGS_DIGEST_DISABLE_SOURCE_FETCH"
REMOTE_SERIES_FETCH_ATTEMPTS = 3


@lru_cache(maxsize=1)
def load_financial_source_data() -> dict[str, Any]:
    raw_text = Path(TECH_ANALYSIS_DATA_PATH).read_text(encoding="utf-8")
    prefix = "window.FINANCIAL_SOURCE_DATA = "
    payload = raw_text[raw_text.index(prefix) + len(prefix) :].strip().rstrip(";")
    return json.loads(payload)


def list_companies() -> list[dict[str, Any]]:
    return sorted((dict(value) for value in COMPANY_REGISTRY.values()), key=lambda item: item["display_order"])


def get_company(company_id: str) -> dict[str, Any]:
    try:
        return dict(COMPANY_REGISTRY[company_id])
    except KeyError as exc:
        raise KeyError(f"Unknown company id: {company_id}") from exc


def _segment_name_token(value: str) -> str:
    normalized = str(value or "").strip().casefold()
    normalized = normalized.replace("&", " and ")
    normalized = normalized.replace("/", " ")
    normalized = re.sub(r"[^a-z0-9\u4e00-\u9fff]+", " ", normalized)
    normalized = re.sub(r"\bservices\b", " service ", normalized)
    return re.sub(r"\s+", " ", normalized).strip()


def _is_direct_segment_alias(alias: str, canonical: str) -> bool:
    alias_token = _segment_name_token(alias)
    canonical_token = _segment_name_token(canonical)
    if not alias_token or not canonical_token:
        return False
    if alias_token == canonical_token:
        return True

    alias_parts = [part for part in alias_token.split(" ") if part]
    canonical_parts = [part for part in canonical_token.split(" ") if part]
    alias_set = set(alias_parts)
    canonical_set = set(canonical_parts)
    overlap = alias_set.intersection(canonical_set)
    similarity = SequenceMatcher(None, alias_token, canonical_token).ratio()

    if len(canonical_parts) == 1:
        canonical_part = canonical_parts[0]
        if any(
            part == canonical_part
            or part.startswith(canonical_part)
            or canonical_part.startswith(part)
            or SequenceMatcher(None, part, canonical_part).ratio() >= 0.84
            for part in alias_parts
        ):
            return True

    if len(overlap) >= max(2, min(len(alias_set), len(canonical_set)) - 1):
        return True
    if len(overlap) >= 2 and similarity >= 0.62:
        return True
    if (alias_token in canonical_token or canonical_token in alias_token) and similarity >= 0.72:
        return True
    return similarity >= 0.9


def get_segment_alias_map(
    company: dict[str, Any],
    *,
    allow_rollups: bool = True,
) -> dict[str, str]:
    alias_map = {
        str(alias).strip(): str(canonical).strip()
        for alias, canonical in dict(company.get("segment_aliases") or {}).items()
        if str(alias).strip() and str(canonical).strip()
    }
    if allow_rollups:
        return alias_map
    return {
        alias: canonical
        for alias, canonical in alias_map.items()
        if _is_direct_segment_alias(alias, canonical)
    }


def _normalize_company_reference_token(value: str) -> str:
    text = str(value or "").strip().casefold()
    if not text:
        return ""
    text = text.replace("&", " and ")
    text = re.sub(
        r"\b(incorporated|inc|corp|corporation|company|co|limited|ltd|holdings|holding|group|plc|sa|nv|classa|classb|classc)\b",
        " ",
        text,
    )
    return re.sub(r"[^0-9a-z\u4e00-\u9fff]+", "", text)


def _company_reference_aliases(company: dict[str, Any]) -> set[str]:
    aliases = {
        str(company.get("id") or ""),
        str(company.get("slug") or ""),
        str(company.get("ticker") or ""),
        str(company.get("name") or ""),
        str(company.get("english_name") or ""),
    }
    english_name = str(company.get("english_name") or "").strip()
    if english_name:
        aliases.add(english_name.replace(".", ""))
        aliases.add(english_name.replace(",", ""))
    return {
        normalized
        for normalized in (_normalize_company_reference_token(alias) for alias in aliases)
        if normalized
    }


def suggest_company_matches(reference: str, limit: int = 5) -> list[dict[str, str]]:
    normalized_reference = _normalize_company_reference_token(reference)
    if not normalized_reference:
        return []
    scored: list[tuple[float, dict[str, str]]] = []
    for company in list_companies():
        aliases = _company_reference_aliases(company)
        best_score = 0.0
        for alias in aliases:
            ratio = SequenceMatcher(None, normalized_reference, alias).ratio()
            if alias.startswith(normalized_reference) or normalized_reference.startswith(alias):
                ratio = max(ratio, 0.92)
            elif normalized_reference in alias or alias in normalized_reference:
                ratio = max(ratio, 0.84)
            best_score = max(best_score, ratio)
        if best_score < 0.55:
            continue
        scored.append(
            (
                best_score,
                {
                    "company_id": str(company.get("id") or ""),
                    "name": str(company.get("name") or ""),
                    "english_name": str(company.get("english_name") or ""),
                    "ticker": str(company.get("ticker") or ""),
                },
            )
        )
    ranked = sorted(scored, key=lambda item: (-item[0], item[1]["company_id"]))
    return [item for _, item in ranked[: max(1, int(limit))]]


def resolve_company_reference(reference: str) -> dict[str, Any]:
    normalized_reference = _normalize_company_reference_token(reference)
    if not normalized_reference:
        raise ValueError("Company reference is empty.")
    exact_matches = [
        company
        for company in list_companies()
        if normalized_reference in _company_reference_aliases(company)
    ]
    if len(exact_matches) == 1:
        return dict(exact_matches[0])
    if len(exact_matches) > 1:
        ranked_exact = sorted(exact_matches, key=lambda item: item["display_order"])
        return dict(ranked_exact[0])

    suggestions = suggest_company_matches(reference, limit=5)
    if suggestions:
        top = suggestions[0]
        top_aliases = _company_reference_aliases(top)
        top_score = max(
            SequenceMatcher(None, normalized_reference, alias).ratio()
            for alias in top_aliases
        )
        if top_score >= 0.82:
            return get_company(top["company_id"])
    raise KeyError(f"Unknown company reference: {reference}")


def normalize_calendar_quarter_input(value: str) -> str:
    raw = str(value or "").strip()
    if not raw:
        raise ValueError("Quarter is empty.")
    compact = re.sub(r"\s+", "", raw).upper()
    direct_match = re.fullmatch(r"(\d{4})Q([1-4])", compact)
    if direct_match:
        return f"{direct_match.group(1)}Q{direct_match.group(2)}"

    patterns = [
        r"^\s*(\d{4})\s*[-/]?\s*Q([1-4])\s*$",
        r"^\s*Q([1-4])\s*[-/]?\s*(\d{4})\s*$",
        r"^\s*(\d{4})\s*年\s*Q([1-4])\s*$",
        r"^\s*(\d{4})\s*年\s*第?\s*([1-4])\s*季度\s*$",
        r"^\s*(\d{4})\s*(?:QUARTER|QTR)\s*([1-4])\s*$",
        r"^\s*(?:QUARTER|QTR)\s*([1-4])\s*(\d{4})\s*$",
    ]
    for pattern in patterns:
        match = re.fullmatch(pattern, raw, re.IGNORECASE)
        if not match:
            continue
        first, second = match.group(1), match.group(2)
        if len(first) == 4:
            year, quarter = first, second
        else:
            year, quarter = second, first
        return f"{int(year):04d}Q{int(quarter)}"
    raise ValueError(f"Unsupported quarter format: {value}. Expected formats like 2025Q4 or Q4 2025.")


def get_quarter_fixture(company_id: str, calendar_quarter: str) -> Optional[dict[str, Any]]:
    fixture = QUARTER_FIXTURES.get((company_id, calendar_quarter))
    return dict(fixture) if fixture else None


def _cache_path(company_id: str) -> Path:
    ensure_directories()
    return CACHE_DIR / f"{company_id}-quarterly-series.json"


def _companyfacts_cache_path(company_id: str) -> Path:
    ensure_directories()
    SEC_COMPANYFACTS_DIR.mkdir(parents=True, exist_ok=True)
    return SEC_COMPANYFACTS_DIR / f"{company_id}-companyfacts.json"


def _source_fetch_disabled() -> bool:
    return os.environ.get(DISABLE_SOURCE_FETCH_ENV) == "1"


def _parse_period(period: str) -> Tuple[int, int]:
    match = re.fullmatch(r"(\d{4})Q([1-4])", period)
    if not match:
        return (0, 0)
    return (int(match.group(1)), int(match.group(2)))


def _sort_periods(periods: List[str]) -> List[str]:
    return sorted(periods, key=_parse_period)


def _period_lte(left: str, right: str) -> bool:
    return _parse_period(left) <= _parse_period(right)


def _shift_period(period: str, delta: int) -> str:
    year, quarter = _parse_period(period)
    if not year:
        return period
    index = year * 4 + (quarter - 1) + int(delta)
    shifted_year = index // 4
    shifted_quarter = index % 4 + 1
    return f"{shifted_year}Q{shifted_quarter}"


def _remap_period_label(period: str, mode: str) -> str:
    year, quarter = _parse_period(period)
    if not year:
        return period
    if mode == "same_year_previous_quarter":
        mapped = {1: 4, 2: 1, 3: 2, 4: 3}[quarter]
        return f"{year}Q{mapped}"
    return period


def _shift_month(year: int, month: int, delta: int) -> tuple[int, int]:
    index = year * 12 + (month - 1) + delta
    shifted_year = index // 12
    shifted_month = index % 12 + 1
    return (shifted_year, shifted_month)


def _calendar_quarter_from_period_end(date_key: str) -> Optional[str]:
    match = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", date_key)
    if not match:
        return None
    year = int(match.group(1))
    month = int(match.group(2))
    counts: dict[str, int] = {}
    for offset in (-2, -1, 0):
        shifted_year, shifted_month = _shift_month(year, month, offset)
        quarter = (shifted_month - 1) // 3 + 1
        label = f"{shifted_year}Q{quarter}"
        counts[label] = counts.get(label, 0) + 1
    return max(counts.items(), key=lambda item: (item[1], item[0]))[0]


def _remap_series_labels(periods: list[str], series: dict[str, Any], mode: str) -> tuple[list[str], dict[str, Any]]:
    if mode == "by_period_end_majority":
        period_meta = series.get("periodMeta", {}) if isinstance(series.get("periodMeta"), dict) else {}
        period_map = {
            period: _calendar_quarter_from_period_end(str(period_meta.get(period, {}).get("date_key") or "")) or period
            for period in periods
        }
        remapped_series: dict[str, Any] = {}
        for key, value in series.items():
            if isinstance(value, dict):
                remapped_series[key] = {period_map.get(period, period): metric for period, metric in value.items()}
            else:
                remapped_series[key] = value
        remapped_periods = _sort_periods(list({period_map.get(period, period) for period in periods}))
        return remapped_periods, remapped_series
    remapped_series: dict[str, Any] = {}
    for key, value in series.items():
        if isinstance(value, dict):
            remapped_series[key] = {_remap_period_label(period, mode): metric for period, metric in value.items()}
        else:
            remapped_series[key] = value
    remapped_periods = _sort_periods([_remap_period_label(period, mode) for period in periods])
    return remapped_periods, remapped_series


def _to_quarter_label(date_key: str) -> Optional[str]:
    match = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", date_key)
    if not match:
        return None
    year = int(match.group(1))
    month = int(match.group(2))
    if month < 1 or month > 12:
        return None
    quarter = (month - 1) // 3 + 1
    return f"{year}Q{quarter}"


def _to_quarter_label_with_fiscal_quarter(date_key: str, fiscal_quarter_token: str) -> Optional[str]:
    date_match = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", date_key)
    quarter_match = re.fullmatch(r"Q([1-4])", str(fiscal_quarter_token or ""))
    if not date_match or not quarter_match:
        return None
    year = int(date_match.group(1))
    month = int(date_match.group(2))
    quarter = int(quarter_match.group(1))
    if quarter == 4 and month <= 3:
        year -= 1
    return f"{year}Q{quarter}"


def _extract_financial_block(html: str) -> str:
    match = re.search(r"financialData:\{([\s\S]*?)\},map:\[", html)
    if not match:
        raise ValueError("Unable to locate financialData block.")
    return match.group(1)


def _extract_array_raw(block: str, key: str) -> str:
    match = re.search(rf"{re.escape(key)}:\[([^\]]*)\]", block)
    if not match:
        raise ValueError(f"Missing field: {key}")
    return match.group(1).strip()


def _extract_first_array_raw(block: str, keys: List[str]) -> str:
    for key in keys:
        try:
            return _extract_array_raw(block, key)
        except ValueError:
            continue
    raise ValueError(f"Missing fields: {', '.join(keys)}")


def _parse_string_array(raw: str) -> list[str]:
    if not raw:
        return []
    return json.loads(f"[{raw}]")


def _parse_number_array(raw: str) -> list[Optional[float]]:
    values: list[Optional[float]] = []
    for token in raw.split(","):
        token = token.strip()
        if not token:
            continue
        if token in {"null", "undefined", "void 0"}:
            values.append(None)
            continue
        value = float(token)
        values.append(value if value == value else None)
    return values


def _extract_optional_number_array(block: str, keys: List[str], length: int) -> list[Optional[float]]:
    try:
        values = _parse_number_array(_extract_first_array_raw(block, keys))
    except ValueError:
        return [None] * length
    if len(values) < length:
        values.extend([None] * (length - len(values)))
    return values[:length]


def _extract_financial_currency(html: str) -> str:
    match = re.search(r'curr:\{[^}]*financial:"([A-Z]{3})"', html)
    return match.group(1) if match else "USD"


def _extract_financial_series(html: str) -> list[dict[str, Any]]:
    block = _extract_financial_block(html)
    date_keys = _parse_string_array(_extract_array_raw(block, "datekey"))
    fiscal_quarter = _parse_string_array(_extract_array_raw(block, "fiscalQuarter"))
    revenue = _parse_number_array(_extract_array_raw(block, "revenue"))
    net_income = _parse_number_array(_extract_first_array_raw(block, ["netinc", "netIncome"]))
    gross_margin_ratio = _extract_optional_number_array(block, ["grossMargin"], len(date_keys))
    max_length = min(len(date_keys), len(fiscal_quarter), len(revenue), len(net_income), len(gross_margin_ratio))
    rows = []
    for index in range(max_length):
        period = _to_quarter_label_with_fiscal_quarter(date_keys[index], fiscal_quarter[index]) or _to_quarter_label(date_keys[index])
        if not period:
            continue
        rows.append(
            {
                "period": period,
                "date_key": date_keys[index],
                "revenue": revenue[index],
                "net_income": net_income[index],
                "gross_margin_pct": gross_margin_ratio[index] * 100 if gross_margin_ratio[index] is not None else None,
            }
        )
    rows.sort(key=lambda item: _parse_period(item["period"]))
    return rows


def _stock_analysis_url(company: dict[str, Any]) -> str:
    ticker = str(company.get("ticker") or company.get("slug") or "").upper()
    market = company.get("market") or ("KRX" if ticker == "SSNLF" else "SEC")
    return market_url({"ticker": ticker, "market": market})


def _build_remote_series(company: dict[str, Any], html: str) -> dict[str, Any]:
    # Current pages display standardized accounts in a table. Older pages
    # embedded arrays in script tags without the table headers.
    if "Fiscal Quarter" in html and "Period Ending" in html:
        rows = parse_tables(html, _stock_analysis_url(company))
        if not rows:
            raise ValueError("No quarterly revenue and earnings in the financial table.")
        return _series_from_quarters(rows, rows[-1]["currency"])
    rows = _extract_financial_series(html)
    currency_code = _extract_financial_currency(html)
    revenue = {}
    earnings = {}
    gross_margin = {}
    period_meta = {}
    periods = []
    for row in rows:
        period = row["period"]
        periods.append(period)
        if row["revenue"] is not None:
            revenue[period] = int(row["revenue"])
        if row["net_income"] is not None:
            earnings[period] = int(row["net_income"])
        if row["gross_margin_pct"] is not None:
            gross_margin[period] = float(row["gross_margin_pct"])
        period_meta[period] = {"date_key": row["date_key"]}

    periods = _sort_periods(periods)
    return {
        "periods": periods,
        "series": {
            "revenue": revenue,
            "earnings": earnings,
            "grossMargin": gross_margin,
            "revenueGrowth": _annual_growth(revenue),
            "roe": {},
            "periodMeta": period_meta,
            "currency_code": currency_code,
        },
    }


def _companyfacts_cache_is_fresh(path: Path, ttl_seconds: int) -> bool:
    if not path.exists():
        return False
    age_seconds = datetime.now(timezone.utc).timestamp() - path.stat().st_mtime
    return age_seconds <= ttl_seconds


def _companyfacts_ttl_seconds() -> int:
    return RECENT_COMPANYFACTS_TTL_SECONDS if date.today().year >= 2025 else HISTORICAL_COMPANYFACTS_TTL_SECONDS


def _load_companyfacts(
    company: dict[str, Any], refresh: bool = False, *, fetch_missing: bool = True
) -> Optional[dict[str, Any]]:
    sec_cik = str(company.get("official_source", {}).get("sec_cik") or "")
    if not sec_cik:
        return None
    cache_path = _companyfacts_cache_path(str(company["id"]))
    if not fetch_missing or _source_fetch_disabled():
        return json.loads(cache_path.read_text(encoding="utf-8")) if cache_path.exists() else None
    if cache_path.exists() and not refresh and _companyfacts_cache_is_fresh(cache_path, _companyfacts_ttl_seconds()):
        return json.loads(cache_path.read_text(encoding="utf-8"))
    url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{sec_cik}.json"
    try:
        with httpx.Client(headers=REQUEST_HEADERS, follow_redirects=True, timeout=40.0) as client:
            response = client.get(url)
            response.raise_for_status()
            payload = response.json()
    except Exception:
        if cache_path.exists():
            return json.loads(cache_path.read_text(encoding="utf-8"))
        return None
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return payload


def _compute_ttm_roe_series(periods: list[str], earnings: dict[str, int], equity: dict[str, int]) -> dict[str, float]:
    roe: dict[str, float] = {}
    for index, period in enumerate(periods):
        if index < 3 or _shift_period(period, -3) != periods[index - 3]:
            continue
        earnings_window = [earnings.get(periods[position]) for position in range(index - 3, index + 1)]
        if any(value is None for value in earnings_window):
            continue
        equity_window = [equity.get(periods[position]) for position in range(max(0, index - 4), index + 1)]
        equity_values = [float(value) for value in equity_window if value not in (None, 0)]
        if len(equity_values) < 2:
            continue
        avg_equity = sum(equity_values) / len(equity_values)
        if avg_equity <= 0:
            continue
        ttm_earnings = sum(float(value) for value in earnings_window if value is not None)
        roe_value = ttm_earnings / avg_equity * 100
        if -100 < roe_value < 250:
            roe[period] = roe_value
    return roe


@lru_cache(maxsize=32)
def _offline_quarters(cik: str) -> list[dict]:
    if not re.fullmatch(r"[0-9]{10}", cik):
        return []
    path = Path(__file__).resolve().parents[1] / "data" / "quarters" / f"{cik}.json.gz"
    if not path.is_file():
        return []
    return json.loads(gzip.decompress(path.read_bytes()))


@lru_cache(maxsize=8)
def _disk_quarters(path: Path, modified_ns: int, size: int) -> list[dict]:
    # Cache the compact normalized rows, never the multi-megabyte source.
    # File metadata invalidates the result on an external cache refresh.
    return extract_quarters(json.loads(path.read_text(encoding="utf-8")), include_cash_only=True)


def _company_quarters(company: dict[str, Any], *, fetch_missing: bool = True) -> list[dict]:
    cache_path = _companyfacts_cache_path(str(company["id"]))
    if cache_path.is_file() and (
        not fetch_missing or _source_fetch_disabled()
        or _companyfacts_cache_is_fresh(cache_path, _companyfacts_ttl_seconds())
    ):
        info = cache_path.stat()
        return _disk_quarters(cache_path, info.st_mtime_ns, info.st_size)
    payload = _load_companyfacts(company, fetch_missing=fetch_missing)
    if payload:
        return extract_quarters(payload, include_cash_only=True)
    return _offline_quarters(str(company.get("official_source", {}).get("sec_cik") or ""))


def _annual_growth(revenue: dict[str, float]) -> dict[str, float]:
    growth = {}
    for period, current in revenue.items():
        previous = revenue.get(_shift_period(period, -4))
        if previous not in (None, 0) and current is not None:
            growth[period] = (current - previous) / abs(previous) * 100
    return growth


def _series_from_quarters(rows: list[dict], preferred_currency_code: Optional[str]) -> dict[str, Any]:
    # SEC rows share a unit and real period boundaries. A missing fiscal quarter
    # must not shift the YoY comparison by one row, or be treated as zero.
    currency = preferred_currency_code or (rows[-1]["currency"] if rows else "")
    revenue, earnings, gross_margin, equity, period_meta = {}, {}, {}, {}, {}
    for row in rows:
        if row["currency"] != currency or (row["revenue"] is None and row["net_income"] is None):
            continue
        period = row["period"]
        if row["revenue"] is not None:
            revenue[period] = row["revenue"]
        if row["net_income"] is not None:
            earnings[period] = row["net_income"]
        if row.get("equity") is not None:
            equity[period] = row["equity"]
        if row.get("gross_profit") is not None and row["revenue"]:
            gross_margin[period] = row["gross_profit"] / row["revenue"] * 100
        period_meta[period] = {
            "date_key": row["end"], "filed": row.get("filed", ""),
            "form": row.get("form", ""), "accn": row.get("accession", ""),
        }
    periods = _sort_periods(list(period_meta))
    return {
        "periods": periods,
        "series": {
            "revenue": revenue,
            "earnings": earnings,
            "grossMargin": gross_margin,
            "revenueGrowth": _annual_growth(revenue),
            "roe": _compute_ttm_roe_series(periods, earnings, equity),
            "equity": equity,
            "periodMeta": period_meta,
            "currency_code": currency,
        },
    }


def _build_companyfacts_series(
    payload: dict[str, Any],
    preferred_currency_code: Optional[str] = None,
) -> dict[str, Any]:
    return _series_from_quarters(extract_quarters(payload), preferred_currency_code)


def get_companyfacts_quarter_supplement(company_id: str, calendar_quarter: str) -> dict[str, Optional[float]]:
    company = get_company(company_id)
    preferred_currency_code = str(company.get("currency_code") or "USD")
    quarter = next(
        (item for item in _company_quarters(company)
         if item["period"] == calendar_quarter and item["currency"] == preferred_currency_code),
        None,
    )
    if not quarter:
        return {}

    def _metric_bn(name: str) -> Optional[float]:
        value = quarter[name]
        return None if value is None else round(value / 1_000_000_000.0, 3)

    operating_cash_flow_bn = _metric_bn("operating_cash_flow")
    capital_expenditures_bn = _metric_bn("capex")
    free_cash_flow_bn = None
    if operating_cash_flow_bn is not None and capital_expenditures_bn is not None:
        free_cash_flow_bn = round(operating_cash_flow_bn - capital_expenditures_bn, 3)
    share_repurchases_bn = _metric_bn("buybacks")
    dividends_bn = _metric_bn("dividends")
    capital_return_bn = None
    if share_repurchases_bn is not None and dividends_bn is not None:
        capital_return_bn = round(float(share_repurchases_bn) + float(dividends_bn), 3)

    return {
        "operating_cash_flow_bn": operating_cash_flow_bn,
        "capital_expenditures_bn": capital_expenditures_bn,
        "free_cash_flow_bn": free_cash_flow_bn,
        "share_repurchases_bn": share_repurchases_bn,
        "dividends_bn": dividends_bn,
        "capital_return_bn": capital_return_bn,
    }


def _merge_official_series(
    periods: list[str],
    series: dict[str, Any],
    official_payload: Optional[dict[str, Any]],
) -> tuple[list[str], dict[str, Any]]:
    if not official_payload:
        return periods, series
    official_periods = list(official_payload.get("periods") or [])
    official_series = dict(official_payload.get("series") or {})
    if not official_periods:
        return periods, series

    merged = dict(series)
    for metric_key in ("revenue", "earnings", "grossMargin", "revenueGrowth", "roe", "equity", "periodMeta"):
        merged[metric_key] = dict(merged.get(metric_key) or {})

    if series.get("currency_code") and series["currency_code"] != official_series.get("currency_code"):
        return periods, series

    # Some historical local labels represent fiscal quarters. Overlay each
    # complete SEC observation as a unit, including its *actual* period end.
    for period in official_periods:
        if not _quarter_has_core_metrics(period, official_series):
            continue
        if period not in periods:
            periods.append(period)
        for key in ("revenue", "earnings", "grossMargin", "equity", "periodMeta"):
            if period in official_series[key]:
                merged[key][period] = official_series[key][period]
            else:
                merged[key].pop(period, None)

    periods = _sort_periods(periods)
    merged["revenueGrowth"] = _annual_growth(merged["revenue"])
    merged["roe"] = _compute_ttm_roe_series(periods, merged["earnings"], merged["equity"])
    return periods, merged


def _fetch_remote_company_series(company: dict[str, Any]) -> dict[str, Any]:
    url = _stock_analysis_url(company)
    last_exc: Optional[Exception] = None
    for _ in range(max(1, int(REMOTE_SERIES_FETCH_ATTEMPTS))):
        try:
            with httpx.Client(headers=REQUEST_HEADERS, follow_redirects=True, timeout=40.0) as client:
                response = client.get(url)
                response.raise_for_status()
                payload = _build_remote_series(company, response.text)
                if not _series_payload_has_core_metrics(payload):
                    raise ValueError("No complete quarterly observations available.")
            cache_path = _cache_path(company["id"])
            cache_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            return payload
        except httpx.HTTPError as exc:
            last_exc = exc
        except ValueError as exc:
            # A different symbol, unsupported period or a changed schema
            # should fall back to SEC data without retrying the same page.
            raise RuntimeError(f"Quarterly series for {company['id']} failed validation.") from exc
    company_id = str(company.get("id") or "")
    raise RuntimeError(
        f"Unable to fetch quarterly series for {company_id} after {REMOTE_SERIES_FETCH_ATTEMPTS} attempts."
    ) from last_exc


def _load_cached_remote_series(company_id: str) -> Optional[dict[str, Any]]:
    cache_path = _cache_path(company_id)
    if not cache_path.exists():
        return None
    return json.loads(cache_path.read_text(encoding="utf-8"))


def get_company_series(company_id: str, *, fetch_missing: bool = True) -> tuple[list[str], dict[str, Any]]:
    company = get_company(company_id)
    if company["data_provider"] == "local":
        dataset = load_financial_source_data()
        periods = dataset["periods"]
        series = dict(dataset["companies"][company["series_key"]])
        series["equity"] = dict(series.get("equity") or {})
        series["currency_code"] = company.get("currency_code", "USD")
        rows = _company_quarters(company, fetch_missing=fetch_missing)
        official_series = _series_from_quarters(rows, series["currency_code"])
        periods, series = _merge_official_series(list(periods), series, official_series)
        series["roe"] = _compute_ttm_roe_series(_sort_periods(list(periods)), dict(series.get("earnings") or {}), dict(series.get("equity") or {}))
        available_periods = [period for period in periods if _quarter_has_core_metrics(period, series)]
        if company.get("quarter_label_mode") not in (None, "natural"):
            available_periods, series = _remap_series_labels(available_periods, series, str(company["quarter_label_mode"]))
            available_periods = [period for period in available_periods if _quarter_has_core_metrics(period, series)]
        return available_periods, series

    rows = _company_quarters(company, fetch_missing=fetch_missing)
    official_series = _series_from_quarters(rows, str(company.get("currency_code") or "USD")) if rows else None

    cached = _load_cached_remote_series(company_id)
    official_has_core_metrics = _series_payload_has_core_metrics(official_series)
    if cached:
        payload = cached
    elif not fetch_missing or _source_fetch_disabled():
        if official_has_core_metrics:
            payload = official_series
        else:
            raise RuntimeError(
                f"Quarterly series cache missing or incomplete for {company_id} while source fetching is disabled."
            )
    else:
        try:
            payload = _fetch_remote_company_series(company)
        except RuntimeError:
            if official_has_core_metrics:
                payload = official_series
            else:
                raise

    periods = list(payload["periods"])
    series = dict(payload["series"])
    series["equity"] = dict(series.get("equity") or {})
    series["currency_code"] = str(series.get("currency_code") or company.get("currency_code") or "USD")
    if official_series and payload is not official_series:
        periods, series = _merge_official_series(periods, series, official_series)
    series["roe"] = _compute_ttm_roe_series(_sort_periods(list(periods)), dict(series.get("earnings") or {}), dict(series.get("equity") or {}))
    if company.get("quarter_label_mode") not in (None, "natural"):
        periods, series = _remap_series_labels(periods, series, str(company["quarter_label_mode"]))
    periods = [period for period in _sort_periods(list(dict.fromkeys(periods))) if _quarter_has_core_metrics(period, series)]
    return periods, series


def get_company_periods(company_id: str, fetch_missing: bool = True) -> list[str]:
    company = get_company(company_id)
    if company["data_provider"] == "local":
        return get_company_series(company_id, fetch_missing=fetch_missing)[0]
    if fetch_missing:
        return get_company_series(company_id)[0]
    cached = _load_cached_remote_series(company_id)
    if cached:
        periods = _sort_periods(list(cached.get("periods") or []))
        series = dict(cached.get("series") or {})
        if company.get("quarter_label_mode") not in (None, "natural"):
            periods, _ = _remap_series_labels(periods, series, str(company["quarter_label_mode"]))
        return periods
    return list(company.get("supported_quarters") or [])


def get_supported_quarters(
    company_id: str,
    history_window: int = 12,
    fetch_missing: bool = True,
) -> list[str]:
    company = get_company(company_id)
    periods, series = get_company_series(company_id) if fetch_missing else (get_company_periods(company_id, fetch_missing=False), {})
    periods = _sort_periods(list(dict.fromkeys(periods)))
    latest_reported_quarter = LATEST_REPORTED_NATURAL_QUARTER_BY_COMPANY.get(company_id) or next(
        reversed(list(company.get("supported_quarters") or [])),
        "",
    )
    if latest_reported_quarter:
        periods = [period for period in periods if _period_lte(period, latest_reported_quarter)]
    if history_window <= 1:
        return [period for period in periods if _quarter_has_core_metrics(period, series)]
    if len(periods) < history_window and not company.get("official_source"):
        return []
    candidates = periods[history_window - 1 :] if len(periods) >= history_window else list(periods)
    return [
        period
        for period in candidates
        if _quarter_is_report_ready(period, periods, series, history_window)
        or _quarter_is_sparse_official_report_ready(company, period, periods, series, history_window)
    ]


def _quarter_has_core_metrics(period: str, series: dict[str, Any]) -> bool:
    if not series:
        return True
    revenue = series.get("revenue", {}).get(period)
    earnings = series.get("earnings", {}).get(period)
    return revenue is not None and earnings is not None


def _series_payload_has_core_metrics(payload: Optional[dict[str, Any]]) -> bool:
    if not payload:
        return False
    periods = [str(period) for period in list(payload.get("periods") or []) if str(period)]
    series = dict(payload.get("series") or {})
    return any(_quarter_has_core_metrics(period, series) for period in periods)


def _periods_are_consecutive_quarters(periods: list[str]) -> bool:
    normalized = [str(period) for period in periods if str(period)]
    if len(normalized) <= 1:
        return True
    ordered = _sort_periods(list(normalized))
    for previous, current in zip(ordered, ordered[1:]):
        previous_year, previous_quarter = _parse_period(previous)
        current_year, current_quarter = _parse_period(current)
        if (current_year * 4 + current_quarter) - (previous_year * 4 + previous_quarter) != 1:
            return False
    return True


def _quarter_is_report_ready(
    period: str,
    periods: list[str],
    series: dict[str, Any],
    history_window: int,
) -> bool:
    if not _quarter_has_core_metrics(period, series):
        return False
    if not series:
        return True
    if period not in periods:
        return False
    end_index = periods.index(period)
    start_index = max(0, end_index - history_window + 1)
    window = periods[start_index : end_index + 1]
    if len(window) < history_window:
        return False
    if not _periods_are_consecutive_quarters(window):
        return False
    complete_count = sum(1 for item in window if _quarter_has_core_metrics(item, series))
    # For one-click report stability, only expose quarters whose historical
    # window has complete revenue + net-income coverage.
    required_count = history_window
    return complete_count >= required_count


def _quarter_is_sparse_official_report_ready(
    company: dict[str, Any],
    period: str,
    periods: list[str],
    series: dict[str, Any],
    history_window: int,
) -> bool:
    if not company.get("official_source"):
        return False
    if company.get("data_provider") == "local":
        return False
    if not _quarter_has_core_metrics(period, series):
        return False
    if period not in periods or not periods:
        return False
    earliest = periods[0]
    earliest_year, earliest_quarter = _parse_period(earliest)
    current_year, current_quarter = _parse_period(period)
    if not earliest_year or not current_year:
        return False
    earliest_index = earliest_year * 4 + (earliest_quarter - 1)
    current_index = current_year * 4 + (current_quarter - 1)
    return (current_index - earliest_index + 1) >= int(history_window)


@lru_cache(maxsize=4)
def load_nvidia_segment_history() -> dict[str, dict[str, Any]]:
    periods, _ = get_company_series("nvidia")
    with open(NVIDIA_SEGMENT_HISTORY_PATH, newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    relevant_periods = periods[-len(rows) :]
    mapping: dict[str, dict[str, Any]] = {}
    for period, row in zip(relevant_periods, rows):
        segments = []
        for name in ["Data Center", "Gaming", "Professional Visualization", "Automotive", "OEM and Other"]:
            value_bn = float(row[name]) / 1000
            segments.append(
                {
                    "name": name,
                    "value_bn": value_bn,
                    "share_pct": float(row[f"{name}_share"]),
                }
            )
        mapping[period] = {
            "segments": segments,
            "source_type": row["source_type"],
            "source_url": row["source_url"],
        }
    return mapping


def get_segment_history(company_id: str) -> dict[str, dict[str, Any]]:
    if company_id == "nvidia":
        return load_nvidia_segment_history()
    return {}
