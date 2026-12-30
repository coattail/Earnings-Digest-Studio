"""Pyodide entry points. The browser supplies statement text, never executable code."""

from __future__ import annotations

import json
import re

from app.services import deck, deck_data
from app.services.company_search import CompanySearchError, resolve_company
from app.services.hk_quarters import fetch_hk, hk_urls
from app.services.mainland import fetch_mainland, mainland_urls
from app.services.us_quarters import fetch_us, us_urls


def _request(ticker, period):
    if not re.fullmatch(r"[12][0-9]{3}Q[1-4]", period):
        raise ValueError("请输入自然季度，例如 2025Q4。")
    company = resolve_company(ticker)
    market = company["market"]
    if market == "HKEX":
        return company, "东方财富（港股）", hk_urls, fetch_hk
    if market == "SEC":
        return company, "东方财富（美股）", us_urls, fetch_us
    if market in {"SHA", "SHE", "BSE"}:
        return company, "东方财富", mainland_urls, fetch_mainland
    raise ValueError("网页版支持沪深北、港股和美股，请检查证券代码。")


def plan(ticker, period):
    """Resolve a symbol using the same offline directory as the local studio."""
    try:
        company, _, urls, _ = _request(ticker, period)
        result = dict(name=company["name"], ticker=company["ticker"], urls=urls(company))
    except CompanySearchError as error:
        choices = " 可选代码包括 " + "、".join(error.suggestions[:5]) + "。" if error.suggestions else ""
        result = dict(message=str(error) + choices)
    except ValueError as error:
        result = dict(message=str(error))
    return json.dumps(result, ensure_ascii=False)


def build_report(ticker, period, responses):
    company, source, _, parse = _request(ticker, period)

    def read(url):
        text = responses.get(url)
        if not text:
            raise OSError("未能取得利润表，请检查网络后重试。")
        return text

    try:
        rows, url = parse(company, read)
    except (ValueError, TypeError, KeyError, OverflowError) as exc:
        raise ValueError("未取得有效的单季利润表，请检查证券代码或稍后重试。") from exc
    rows = deck_data._usable(rows)
    available = sorted({r["period"] for r in rows})
    if not available:
        raise ValueError("该公司暂无可用的单季营收和净利润。仅披露半年报或年报时无法推算单季值。")
    if period not in available:
        raise ValueError(f"未取得 {period} 的单季数据。最近可用季度为 {'、'.join(available[-8:])}。")
    series = deck_data.select_series(company, rows, period, source, url, "在线")
    current = next(r for r in series["rows"] if r["period"] == period)
    issuer = current.get("issuer_name")
    if issuer and len(issuer) <= 32 and company["name"] == company["english_name"]:
        company["name"] = issuer
    model = deck.build_model(series)
    return dict(
        html=deck.render(model), name=company["name"], ticker=company["ticker"],
        period=period, pages=len(model["pages"]), source=source,
        end=current["end"], currency=current["currency"],
    )


def generate(ticker, period, responses_json):
    try:
        result = build_report(ticker, period, json.loads(responses_json))
    except (OSError, ValueError) as error:
        result = dict(message=str(error))
    return json.dumps(result, ensure_ascii=False)
