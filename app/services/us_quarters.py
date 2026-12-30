"""Read Eastmoney US single-quarter reports without a server or a trading-currency assumption."""

from __future__ import annotations

import json
import math
import re
from datetime import date
from urllib.parse import urlencode

_API = "https://datacenter.eastmoney.com/securities/api/data/v1/get"
# Eastmoney has separate income and balance sheet templates for ordinary
# businesses (004), banks (001) and insurers (002). Net income is attributable
# to the parent, before any preference dividends.
_INCOME = {
    "004001999": "revenue", "004015999": "net_income", "004005999": "gross_profit",
    "004009999": "operating_income", "004003999": "cost_of_revenue",
    "004017004": "eps", "004007001": "research_development",
    "001008999": "revenue", "001015999": "net_income", "001017004": "eps",
    "001005999": "net_interest_income", "001007999": "noninterest_income",
    "002001999": "revenue", "002011999": "net_income", "002013004": "eps",
}
_CASH = {
    "003999": "operating_cash_flow", "005002": "capex",
    "007002": "buybacks", "007005": "dividends",
}
_BALANCE = {
    "004005999": "assets", "004011999": "liabilities", "004017999": "equity",
    "004001999": "current_assets", "004007999": "current_liabilities",
    "004001001": "cash", "004001016": "short_investments", "004001008": "inventory",
    "001001999": "assets", "001003999": "liabilities", "001009999": "equity",
    "002001999": "assets", "002003999": "liabilities", "002009999": "equity",
    "002001001": "cash", "002001008": "short_investments",
}
_BALANCE_PERIOD = {"Q1": "Q1", "Q6": "Q2", "Q9": "Q3", "FY": "Q4"}


def _ticker(company):
    ticker = company.get("ticker", "").upper()
    if company.get("market", "SEC") != "SEC" or not re.fullmatch(
        r"[A-Z][A-Z0-9]{0,11}(?:[.-][A-Z0-9]{1,3})?", ticker
    ):
        raise ValueError("需要美股证券代码。")
    return ticker.replace("-", "_").replace(".", "_")


def us_urls(company):
    """Three independent GETs so a browser can retrieve all statements in parallel."""
    ticker = _ticker(company)
    urls = []
    for report, fields in (
        ("RPT_USF10_FN_INCOME", _INCOME),
        ("RPT_USSK_FN_CASHFLOW", _CASH),
        ("RPT_USF10_FN_BALANCE", _BALANCE),
    ):
        columns = (
            "SECUCODE,SECURITY_CODE,SECURITY_NAME_ABBR,ORG_CODE,ORG_TYPE,REPORT_DATE,"
            "REPORT,REPORT_TYPE,CURRENCY_ABBR,STD_ITEM_CODE,AMOUNT"
        )
        criteria = f'(SECURITY_CODE="{ticker}")'
        if fields is not _BALANCE:
            columns += ",START_DATE"
            criteria += '(REPORT_TYPE="单季报")'
        codes = ",".join(f'"{code}"' for code in fields)
        urls.append(_API + "?" + urlencode({
            "reportName": report, "columns": columns, "filter": criteria + f"(STD_ITEM_CODE in ({codes}))",
            "pageNumber": 1, "pageSize": 600, "sortColumns": "REPORT_DATE", "sortTypes": -1,
            "source": "F10", "client": "PC",
        }))
    return urls


def us_url(company):
    return us_urls(company)[0]


def _index(raw, ticker, fields):
    payload = json.loads(raw)
    result = payload.get("result") if isinstance(payload, dict) and payload.get("success") is not False else None
    if not isinstance(result, dict) or not isinstance(result.get("data"), list):
        raise ValueError("东方财富未返回有效的美股财务表。")
    records = {}
    today = date.today()
    for item in result["data"]:
        if not isinstance(item, dict) or item.get("SECURITY_CODE") != ticker:
            continue
        security = str(item.get("SECUCODE", ""))
        currency = str(item.get("CURRENCY_ABBR", ""))
        org = item.get("ORG_CODE")
        code = str(item.get("STD_ITEM_CODE", ""))
        field = fields.get(code)
        if (
            not field or not isinstance(org, str) or not org
            or not re.fullmatch(re.escape(ticker) + r"\.[A-Z]{1,4}", security)
            or not re.fullmatch("[A-Z]{3}", currency)
        ):
            continue
        if fields is not _CASH and item.get("ORG_TYPE", code[:3]) != code[:3]:
            continue
        fiscal = re.fullmatch(r"([0-9]{4})/(Q[123469]|FY)", str(item.get("REPORT", "")))
        if not fiscal:
            continue
        year, quarter = int(fiscal[1]), fiscal[2]
        try:
            end = date.fromisoformat(str(item.get("REPORT_DATE"))[:10])
            start = None
            if fields is _BALANCE:
                quarter = _BALANCE_PERIOD[quarter]
            else:
                if item.get("REPORT_TYPE") != "单季报" or quarter not in ("Q1", "Q2", "Q3", "Q4"):
                    continue
                start = date.fromisoformat(str(item.get("START_DATE"))[:10])
                if not 70 <= (end - start).days + 1 <= 119:
                    continue
            if end > today or abs(year - end.year) > 1 or isinstance(item.get("AMOUNT"), bool):
                continue
            amount = float(item["AMOUNT"])
            if not math.isfinite(amount) or abs(amount) > 1e21:
                continue
        except (KeyError, ValueError, TypeError, OverflowError):
            continue
        if field in ("capex", "buybacks", "dividends"):
            if amount > 0:  # Positive reversals aren't cash spent.
                continue
            amount = abs(amount)
        key = (security, org, currency, year, quarter, end, start)
        row = records.setdefault(key, {})
        if fields is _INCOME:
            row["issuer_name"] = str(item.get("SECURITY_NAME_ABBR") or ticker)
        # Conflicting entries are unusable even if identical values repeat later.
        row[field] = amount if field not in row or row[field] == amount else None
    return {key: {k: v for k, v in row.items() if v is not None} for key, row in records.items()}


def fetch_us(company, fetch):
    """Convert matching reports into ascending calendar quarters, preserving original amounts."""
    ticker = _ticker(company)
    income_url, cash_url, balance_url = us_urls(company)
    income = _index(fetch(income_url), ticker, _INCOME)
    if not income:
        return [], income_url

    def optional(url, fields):
        try:
            return _index(fetch(url), ticker, fields)
        except (KeyError, OSError, TypeError, ValueError):
            return {}

    cash = optional(cash_url, _CASH)
    balances = optional(balance_url, _BALANCE)
    results = {}
    # Tickers can be reassigned to an unrelated issuer after delisting.
    latest_end = max(key[5] for key in income)
    issuers = {key[1] for key in income if key[5] == latest_end}
    if len(issuers) != 1:
        raise ValueError("美股证券代码对应多家公司，无法确认报表归属。")
    for key, amounts in income.items():
        if key[1] not in issuers or not {"revenue", "net_income"} <= amounts.keys():
            continue
        _, _, currency, year, quarter, end, start = key
        # STD_REPORT_DATE tracks the fiscal quarter, not calendar time.
        midpoint = start + (end - start) // 2
        period = f"{midpoint.year}Q{(midpoint.month - 1) // 3 + 1}"
        row = dict(
            period=period, fiscal_year=year, fiscal_quarter=quarter,
            start=start.isoformat(), end=end.isoformat(), currency=currency,
            derived=[], notes=[], **amounts,
        )
        if cash.get(key):
            row.update(cash[key], cash_flow_url=cash_url)
        balance = balances.get(key[:-1] + (None,))
        if balance and {"assets", "liabilities", "equity"} <= balance.keys():
            gap = balance["assets"] - balance["liabilities"] - balance["equity"]
            if abs(gap) > max(1, abs(balance["assets"]) * 0.0001):
                balance = None
        if balance:
            row.update(balance, balance_sheet_url=balance_url)
        results[period] = row if period not in results else None
    return [results[p] for p in sorted(results) if results[p] is not None], income_url
