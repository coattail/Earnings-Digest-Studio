"""Read Eastmoney's original-currency Hong Kong statements in a browser or Python."""

from __future__ import annotations

import json
import re
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from typing import NamedTuple
from urllib.parse import urlencode

_API = "https://datacenter.eastmoney.com/securities/api/data/v1/get"
_QUARTERS = {"003": 1, "002": 2, "004": 3, "001": 4}
_DAY = timedelta(days=1)
# The item prefixes denote different statement templates. Financial companies
# report total operating income (经营收入总额) instead of 营运收入.
_INCOME = {
    "004001999": "revenue",
    "004007999": "gross_profit",
    "004010999": "operating_income",
    "004025002": "net_income",
    "004005001": "cost_of_revenue",
    "001003999": "revenue", "001025002": "net_income", "001010999": "operating_income",
    "001001999": "net_interest_income",
    "002003999": "revenue", "002014002": "net_income", "002010999": "operating_income",
    "003003999": "revenue", "003015002": "net_income", "003010999": "operating_income",
}
_CASH = {
    "003999": "operating_cash_flow",
    "005005": "capex",
    "007008": "buybacks",
    "007004": "dividends",
}
_BALANCE = {
    "004009999": "assets",
    "004025999": "liabilities",
    "004036999": "equity",
    "004002010": "cash",
    "004002001": "inventory",
    "004002999": "current_assets",
    "004011999": "current_liabilities",
    "001001999": "assets", "001002999": "liabilities", "001011999": "equity",
    "002001999": "assets", "002002999": "liabilities", "002011999": "equity",
    "003005999": "assets", "003019999": "liabilities", "003029999": "equity",
}


class _Identity(NamedTuple):
    issuer: str
    template: str
    standard: str
    currency: str
    fiscal: date


def _security(company):
    match = re.fullmatch(r"([0-9]{1,5})\.HK", company.get("ticker", "").upper())
    if company.get("market", "HKEX") != "HKEX" or not match or not int(match[1]):
        raise ValueError("需要港交所证券代码。")
    return match[1].zfill(5) + ".HK"


def _url(security, report, fields):
    codes = ",".join(f'"{key}"' for key in fields)
    return _API + "?" + urlencode(
        dict(
            reportName=report,
            columns="ALL",
            filter=f'(SECUCODE="{security}")(STD_ITEM_CODE in ({codes}))',
            pageSize=500,
            sortColumns="REPORT_DATE",
            sortTypes=-1,
            source="F10",
            client="PC",
        )
    )


def hk_urls(company):
    security = _security(company)
    return (
        _url(security, "RPT_HKF10_FN_INCOME", _INCOME),
        _url(security, "RPT_CUSTOM_HKSK_APPFN_CASHFLOW", _CASH),
        _url(security, "RPT_HKF10_FN_BALANCE", _BALANCE),
    )


def hk_url(company):
    return hk_urls(company)[0]


def _date(value):
    return date.fromisoformat(str(value)[:10])


def _month(first, offset):
    year, month = divmod(first.month - 1 + offset, 12)
    return date(first.year + year, month + 1, 1)


def _items(raw, cash):
    payload = json.loads(raw, parse_float=Decimal)
    result = payload.get("result") if isinstance(payload, dict) and payload.get("success") else None
    if not isinstance(result, dict) or not isinstance(result.get("data"), list):
        raise ValueError("东方财富未返回有效港股财务表。")
    for group in result["data"]:
        if not isinstance(group, dict):
            continue
        items = group.get("VALUE_LIST") if cash else [group]
        if isinstance(items, list):
            for item in items:
                if isinstance(item, dict):
                    yield group.get("REPORT_DATE"), item


def _index(raw, security, fields):
    """Index YTD line items by actual end date, rejecting conflicting statements."""
    statements = {}
    blocked = set()
    today = date.today()
    for report_date, item in _items(raw, fields is _CASH):
        if item.get("SECUCODE") != security or item.get("SECURITY_CODE") != security[:5]:
            continue
        code = str(item.get("STD_ITEM_CODE"))
        field = fields.get(code)
        q = _QUARTERS.get(str(item.get("DATE_TYPE_CODE")))
        org = item.get("ORG_CODE")
        template = item.get("ORG_TYPE")
        standard = item.get("ACCOUNT_STANDARD")
        # The MAININDICATOR table's CURRENCY can be the trading currency.
        currency = item.get("CURRENCY_ABBR" if fields is _CASH else "CURRENCY_CODE")
        if not field or not q or not org or not standard or (fields is not _CASH and code[:3] != template):
            continue
        if not isinstance(currency, str) or not re.fullmatch("[A-Z]{3}", currency):
            continue
        try:
            end = _date(report_date)
            if end > today or (end + _DAY).day != 1:
                continue
            start = _month(end + _DAY, -3 * q)
            fiscal = _month(start, 12) - _DAY
            if _date(item.get("ORIG_FISCAL_YEAR")) != fiscal:
                continue
            if fields is not _BALANCE and _date(item.get("START_DATE")) != start:
                continue
            amount = Decimal(str(item.get("AMOUNT")))
            if not amount.is_finite() or abs(amount) > Decimal("1e21"):
                continue
        except (ValueError, InvalidOperation, OverflowError):
            continue
        identity = _Identity(org, template, standard, currency, fiscal)
        key, totals = statements.setdefault(end, (identity, {}))
        if key != identity or (field in totals and totals[field] != amount):
            blocked.add(end)
        totals[field] = amount
    return {end: entry for end, entry in statements.items() if end not in blocked}


def _optional(fetch, url, security, fields):
    try:
        return _index(fetch(url), security, fields)
    except (KeyError, OSError, ValueError, TypeError):
        return {}


def _values(table, end, identity):
    entry = table.get(end)
    return entry[1] if entry and entry[0] == identity else {}


def _flows(table, end, start, identity, quarter):
    values = _values(table, end, identity)
    if quarter == 1:
        return dict(values)
    previous = _values(table, start - _DAY, identity)
    return {k: value - previous[k] for k, value in values.items() if k in previous}


def fetch_hk(company, fetch):
    """Return single-quarter rows and the income URL. Never divide semiannual values."""
    security = _security(company)
    income_url, cash_url, balance_url = hk_urls(company)
    income = _index(fetch(income_url), security, _INCOME)
    if not income:
        return [], income_url
    cash = _optional(fetch, cash_url, security, _CASH)
    balance = _optional(fetch, balance_url, security, _BALANCE)
    rows = {}
    issuer = income[max(income)][0].issuer
    for end, (identity, _) in sorted(income.items()):
        if identity.issuer != issuer:
            continue
        fiscal = identity.fiscal
        quarter = 4 - ((fiscal.year - end.year) * 12 + fiscal.month - end.month) // 3
        start = _month(end + _DAY, -3)
        mid = start + (end - start) // 2
        amounts = _flows(income, end, start, identity, quarter)
        if not {"revenue", "net_income"} <= amounts.keys():
            continue
        row = dict(
            period=f"{mid.year}Q{(mid.month - 1) // 3 + 1}",
            fiscal_year=fiscal.year,
            fiscal_quarter=f"Q{quarter}",
            currency=identity.currency,
            start=start.isoformat(),
            end=end.isoformat(),
            notes=[],
        )
        flows = _flows(cash, end, start, identity, quarter)
        if identity.template != "004":
            flows.pop("capex", None)  # Do not infer industrial free cash flow for financial companies.
        for field in ("capex", "buybacks", "dividends"):
            if field in flows:
                outflow = -flows.pop(field)
                if outflow >= 0:
                    flows[field] = outflow
        if flows:
            row["cash_flow_url"] = cash_url
            amounts.update(flows)
        row["derived"] = list(amounts) if quarter > 1 else []
        balances = _values(balance, end, identity)
        if {"assets", "liabilities", "equity"} <= balances.keys():
            gap = balances["assets"] - balances["liabilities"] - balances["equity"]
            if abs(gap) > max(1, abs(balances["assets"]) * Decimal(".0001")):
                balances = {}
        if balances:
            row["balance_sheet_url"] = balance_url
            amounts.update(balances)
        row.update({key: float(value) for key, value in amounts.items()})
        period = row["period"]
        rows[period] = row if period not in rows else None
    return [row for row in rows.values() if row is not None], income_url
