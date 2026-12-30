"""Choose one attributable financial series. Never splice currencies or fill gaps with estimates."""

from __future__ import annotations

import csv
import gzip
import io
import json
import math
import os
import re
import time
import uuid
from datetime import date
from threading import Lock

from ..config import BUNDLED_NVIDIA_SEGMENT_HISTORY_PATH, CACHE_DIR, ROOT_DIR
from .mainland import fetch_mainland, mainland_url
from .quarter_facts import extract_quarters
from .seed_data import QUARTER_FIXTURES

MAX_UPLOAD = 2 * 1024 * 1024
CSV_FIELDS = (
    "period,currency,revenue,net_income,gross_profit,operating_income,eps,"
    "operating_cash_flow,capex,cash,assets,liabilities,equity,debt,inventory,"
    "research_development,dividends,buybacks,current_assets,current_liabilities,short_investments"
).split(",")
TEMPLATE = (
    ",".join(CSV_FIELDS)
    + "\r\n"
    + "\r\n".join(
        [
            "2024Q4,CNY,97000000,9700000,40000000,12200000,0.97,11500000,4200000,24500000,128000000,71000000,57000000,22000000,9200000,13000000,0,0,62000000,27000000,2000000",
            "2025Q1,CNY,95000000,8100000,38000000,11200000,0.81,9700000,6300000,27000000,130000000,70000000,60000000,22000000,9800000,14700000,0,0,64000000,29000000,2000000",
            "2025Q2,CNY,103000000,10200000,42000000,13700000,1.02,12400000,5000000,29400000,132000000,68000000,64000000,21000000,8800000,15200000,4000000,0,65000000,28500000,2000000",
            "2025Q3,CNY,115000000,13700000,49500000,17600000,1.37,17500000,5600000,34500000,140000000,69500000,70500000,19800000,9600000,15600000,5000000,0,68000000,28000000,2000000",
            "2025Q4,CNY,120000000,15500000,54000000,19800000,1.55,18600000,6800000,42100000,145000000,66500000,78500000,17000000,10500000,16000000,0,3000000,71000000,28000000,2500000",
        ]
    )
    + "\r\n"
)
_FETCH_LOCK = Lock()
_LAST_REQUEST = 0.0


def quarter(text: str) -> str:
    from .local_data import normalize_calendar_quarter_input

    try:
        text = re.sub(r"第?([一二三四])季(度)?", lambda m: str("一二三四".index(m[1]) + 1) + "季度", text)
        normalized = normalize_calendar_quarter_input(text)
        if 1900 <= int(normalized[:4]) <= 2200:
            return normalized
    except ValueError:
        pass
    raise ValueError("季度格式无效，请使用 2025Q4、Q4 2025 或 2025 年第四季度。")


def parse_csv(content: bytes) -> list[dict]:
    if not content or len(content) > MAX_UPLOAD:
        raise ValueError("CSV 不能为空，文件大小上限为 2 MB。")
    try:
        reader = csv.DictReader(io.StringIO(content.decode("utf-8-sig")), strict=True)
        header = [key.strip().lower() for key in (reader.fieldnames or [])]
        if len(header) != len(set(header)) or set(header) - set(CSV_FIELDS):
            raise ValueError("CSV 列名重复或无法识别，请按示例模板填写。")
        if set(CSV_FIELDS[:4]) - set(header):
            raise ValueError("CSV 必须包含 period、currency、revenue、net_income 四列。")
        reader.fieldnames = header
        results = {}
        for record in reader:
            if None in record or len(results) >= 400:
                raise ValueError("请检查 CSV 的列数和分隔符，最多可导入 400 个季度。")
            item = {k: (v or "").strip() for k, v in record.items()}
            period = quarter(item["period"])
            currency = item["currency"].upper()
            if not re.fullmatch("[A-Z]{3}", currency):
                raise ValueError(f"{period} 缺少三位币种代码，例如 CNY。")
            if period in results or any(r["currency"] != currency for r in results.values()):
                raise ValueError("同一 CSV 中季度不可重复，币种必须一致。")
            row = dict(period=period, currency=currency, derived=[], notes=[])
            for key in CSV_FIELDS[2:]:
                raw = item.get(key, "")
                if not raw and key not in ("revenue", "net_income"):
                    continue
                if not re.fullmatch(r"[+-]?(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d+)?", raw):
                    raise ValueError(f"{period} 的 {key} 请填写原币金额，不要包含符号、百分号或公式。")
                n = float(raw.replace(",", ""))
                if (
                    not math.isfinite(n)
                    or abs(n) > 1e21
                    or (key in {"capex", "dividends", "buybacks"} and n < 0)
                ):
                    raise ValueError(f"{period} 的 {key} 超出范围，支出金额请填正数。")
                row[key] = n
            if {"assets", "liabilities", "equity"} <= set(row):
                if abs(row["assets"] - row["liabilities"] - row["equity"]) > max(
                    1, abs(row["assets"]) * 0.002
                ):
                    raise ValueError(f"{period} 资产与负债、权益合计不符，请检查金额单位。")
            results[period] = row
    except (UnicodeError, csv.Error) as exc:
        raise ValueError("文件解析失败，请使用逗号分隔的 UTF-8 CSV。") from exc
    return [results[k] for k in sorted(results)]


def _fetch(url, *, sec=False):
    import httpx

    global _LAST_REQUEST
    user_agent = "EarningsDigestStudio/1.0 (+https://github.com/coattail/Earnings-Digest-Studio)"
    headers = {
        "User-Agent": (os.getenv("EARNINGS_DIGEST_SEC_USER_AGENT") or user_agent) if sec else user_agent
    }
    with _FETCH_LOCK:
        time.sleep(max(0, 0.3 - (time.monotonic() - _LAST_REQUEST)))
        _LAST_REQUEST = time.monotonic()
    with httpx.stream("GET", url, headers=headers, timeout=httpx.Timeout(18, connect=6)) as response:
        response.raise_for_status()
        buf = bytearray()
        for chunk in response.iter_bytes():
            buf.extend(chunk)
            if len(buf) > 64 * 1024 * 1024:
                raise ValueError("数据源响应过大。")
    return buf.decode("utf-8")


def _load_rows(company, sec, refresh, disabled, mainland=False):
    import httpx

    from .market_data import enrich_market_rows, market_url, parse_tables

    cik = company.get("cik", "")
    if sec:
        if not re.fullmatch(r"\d{10}", cik):
            return [], "", ""
        url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
    elif mainland:
        url = mainland_url(company)
    else:
        url = market_url(company)
    key = "sec-" + cik if sec else "market-" + re.sub(r"[^a-zA-Z0-9.-]", "_", company["ticker"])
    path = CACHE_DIR / "decks-v2" / (("cn-" if mainland else "") + key + ".json")
    cached = []
    if path.is_file():
        try:
            cached = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(cached, list) or not all(
                isinstance(item, dict) and "period" in item for item in cached
            ):
                cached = []
            if cached and not refresh and time.time() - path.stat().st_mtime < 43200:
                return cached, url, "缓存"
        except (ValueError, OSError):
            pass
    if not disabled:
        try:
            if mainland:
                rows, url = fetch_mainland(company, _fetch)
            elif sec:
                payload = json.loads(_fetch(url, sec=True))
                if str(payload.get("cik")).zfill(10) != cik:
                    raise ValueError("CIK 不匹配。")
                rows = extract_quarters(payload)
            else:
                rows = enrich_market_rows(parse_tables(_fetch(url), url), url, _fetch)
            if rows:
                path.parent.mkdir(exist_ok=True, parents=True)
                temp = path.with_suffix("." + uuid.uuid4().hex + ".tmp")
                temp.write_text(json.dumps(rows, allow_nan=False), encoding="utf-8")
                temp.replace(path)
                return rows, url, "在线"
        except (httpx.HTTPError, OSError, ValueError, TypeError, AttributeError):
            pass
    return cached, url, "历史缓存"


def _supplement(company, row):
    """Only attach segment data when dates, revenue and currency reconcile."""
    period = row["period"]
    if row["currency"] != "USD":
        return
    if company["id"] == "nvidia":
        with BUNDLED_NVIDIA_SEGMENT_HISTORY_PATH.open(encoding="utf-8-sig") as f:
            for item in csv.DictReader(f):
                if item["quarter_end"] != row.get("end"):
                    continue
                segments = {k: float(item[k]) * 1e6 for k in company["segment_order"]}
                if abs(sum(segments.values()) - row["revenue"]) <= 1:
                    row["segments"] = segments
                    row["segment_url"] = item["source_url"]
    f = QUARTER_FIXTURES.get((company["id"], period))
    if (
        not f
        or f["period_end"] != row.get("end")
        or abs(f["latest_kpis"]["revenue_bn"] * 1e9 - row["revenue"]) > 1
    ):
        return
    segments = {s["name"]: s["value_bn"] * 1e9 for s in f.get("current_segments", [])}
    if segments and abs(sum(segments.values()) - row["revenue"]) <= 1:
        row["segments"] = segments
        row["release"] = f["sources"][0]
    if (company["id"], period) == ("nvidia", "2025Q4"):
        row.update(
            eps=f["latest_kpis"]["gaap_eps"],
            outlook=f["guidance"]["revenue_bn"] * 1e9,
            risks=f["risks"],
            themes=f["management_themes"],
            release=f["sources"][0],
        )


def _usable(rows):
    return [
        r
        for r in rows
        if r.get("revenue") is not None
        and r.get("net_income") is not None
        and (not r.get("end") or r["end"] <= date.today().isoformat())
    ]


def load_series(query, period, refresh=False, content=None):
    if content is not None:
        company = dict(name=query, english_name="", id="csv", ticker="", market="CSV", cik="")
        rows = parse_csv(content)
        kind, url, state = "用户导入", "", "CSV"
    else:
        from .company_search import resolve_company

        company = resolve_company(query)
        cik = company.get("cik", "")
        disabled = os.getenv("EARNINGS_DIGEST_DISABLE_SOURCE_FETCH", "").lower() in ("1", "true", "yes", "on")
        frozen = ROOT_DIR / "app/data/quarters" / f"{cik}.json.gz"
        examples = (
            _usable(json.loads(gzip.decompress(frozen.read_bytes())))
            if re.fullmatch(r"\d{10}", cik) and frozen.exists()
            else []
        )
        ready = any(r["period"] == period for r in examples)
        rows, url, state = _load_rows(company, True, refresh, disabled or (ready and not refresh))
        rows = _usable(rows)
        kind = "SEC Companyfacts"
        if ready and not any(r["period"] == period for r in rows):
            rows, state = examples, "内置快照"
        available = {r["period"] for r in rows + examples}
        providers = []
        if company["market"] in {"SHA", "SHE", "BSE"}:
            providers.append("东方财富")
        if company["market"] != "BSE":
            providers.append("Stock Analysis")
        for provider in providers:
            if any(r["period"] == period for r in rows):
                break
            market, other_url, other_state = _load_rows(
                company, False, refresh, disabled, mainland=provider == "东方财富"
            )
            market = _usable(market)
            available.update(r["period"] for r in market)
            if any(r["period"] == period for r in market):
                rows, kind, url, state = market, provider, other_url, other_state
        if not any(r["period"] == period for r in rows):
            if available:
                raise ValueError(
                    f"未取得 {period} 的单季营收与净利润。最近可用季度为 {'、'.join(sorted(available)[-5:])}，也可导入 CSV。"
                )
            raise ValueError("当前没有可用的单季数据。请检查网络、证券代码与报表披露情况，或导入 CSV。")
        if kind == "SEC Companyfacts":
            for r in rows:
                if r["period"] <= period:
                    _supplement(company, r)
    return select_series(company, rows, period, kind, url, state)


def select_series(company, rows, period, kind, url, state):
    """Select exactly the requested quarter, retaining its currency and prior history."""
    matched = [r for r in rows if r["period"] == period]
    if len(matched) != 1:
        raise ValueError(f"请确认 {period} 有且仅有一份可用季度报表。")
    current = matched[0]
    rows = [r for r in rows if r["period"] <= period and r["currency"] == current["currency"]]
    if len({r["period"] for r in rows}) != len(rows):
        raise ValueError("财年变更造成重复期间，请按单季整理后导入 CSV。")
    return dict(company=company, rows=rows, source=kind, url=url, state=state)
