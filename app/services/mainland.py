"""Convert Eastmoney's consolidated A-share YTD statements to CNY quarters."""

from __future__ import annotations

import json
import re
from datetime import date
from decimal import Decimal, InvalidOperation
from urllib.parse import urlencode

# The browser adapter provides a local response lookup and does not ship httpx.
try:
    from httpx import HTTPError
except ModuleNotFoundError:
    HTTPError = OSError

_API = "https://datacenter-web.eastmoney.com/api/data/v1/get"
_ENDS = ("03-31", "06-30", "09-30", "12-31")
_DATE_CODES = ("003", "002", "004", "001")
_INCOME = {
    "revenue": "TOTAL_OPERATE_INCOME",
    "net_income": "PARENT_NETPROFIT",
    "operating_income": "OPERATE_PROFIT",
    "cost_of_revenue": "OPERATE_COST",
    "net_interest_income": "INTEREST_NI",
}
_CASHFLOW = {"operating_cash_flow": "NETCASH_OPERATE", "capex": "CONSTRUCT_LONG_ASSET"}
_BALANCE = {
    "assets": "TOTAL_ASSETS",
    "liabilities": "TOTAL_LIABILITIES",
    "equity": "TOTAL_EQUITY",
    "inventory": "INVENTORY",
    "monetary_funds": "MONETARYFUNDS",
}


def _security(company):
    match = re.fullmatch(r"([0-9]{6})\.(SS|SH|SZ|BJ)", company.get("ticker", "").upper())
    if not match:
        raise ValueError("需要沪深北交易所证券代码。")
    code, exchange = match.groups()
    exchange = "SH" if exchange == "SS" else exchange
    return f"{code}.{exchange}"


def _url(security, table):
    return (
        _API
        + "?"
        + urlencode(
            {
                "reportName": "RPT_DMSK_FN_" + table,
                "columns": "ALL",
                "filter": f'(SECURITY_CODE="{security[:6]}")',
                "pageSize": 200,
                "sortColumns": "REPORT_DATE",
                "sortTypes": -1,
            }
        )
    )


def mainland_url(company):
    return _url(_security(company), "INCOME")


def mainland_urls(company):
    security = _security(company)
    return [_url(security, table) for table in ("INCOME", "CASHFLOW", "BALANCE")]


def _index(raw, security):
    result = json.loads(raw, parse_float=Decimal)
    data = result.get("result") if isinstance(result, dict) and result.get("success") is not False else None
    if not isinstance(data, dict) or not isinstance(data.get("data"), list):
        raise ValueError("东方财富未返回有效财务表。")
    rows = {}
    for row in data["data"]:
        if (
            not isinstance(row, dict)
            or row.get("SECUCODE") != security
            or row.get("SECURITY_CODE") != security[:6]
        ):
            continue
        if row.get("REPORT_TYPE_CODE", "001") != "001":
            continue
        end = str(row.get("REPORT_DATE", ""))[:10]
        if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", end) or end[5:] not in _ENDS:
            continue
        if end > date.today().isoformat():
            continue
        q = _ENDS.index(end[5:])
        if row.get("DATE_TYPE_CODE", _DATE_CODES[q]) != _DATE_CODES[q]:
            continue
        # Ambiguous quarters are unsuitable both as a result and as a baseline.
        key = (int(end[:4]), q + 1)
        rows[key] = row if key not in rows or rows[key] == row else {}
    return rows


def _money(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        amount = Decimal(str(value))
    except InvalidOperation:
        return None
    if amount.is_finite() and abs(amount) <= Decimal("1e21"):
        return amount
    return None


def _issuer(row, org):
    return row if row and row.get("ORG_CODE") == org else {}


def _flows(mapping, current, previous, quarter):
    result = {}
    for metric, field in mapping.items():
        amount = _money(current.get(field))
        if amount is None:
            continue
        if quarter != 1:
            earlier = _money(previous.get(field))
            if earlier is None:
                continue
            amount -= earlier
        if metric == "capex" and amount < 0:
            continue
        result[metric] = amount
    return result


def _optional(fetch, url, security):
    try:
        return _index(fetch(url), security)
    except (HTTPError, OSError, ValueError, TypeError):
        return {}


def fetch_mainland(company, fetch):
    """Return ascending single-quarter records and the income source URL.

    Single-quarter cash flows require an adjacent baseline within the same
    fiscal year, while balance sheet values always describe the report date.
    """
    security = _security(company)
    income_url, cash_url, balance_url = mainland_urls(company)
    income = _index(fetch(income_url), security)
    if not income:
        return [], income_url
    cash = _optional(fetch, cash_url, security)
    balance = _optional(fetch, balance_url, security)
    results = []
    for (year, quarter), current in sorted(income.items()):
        key, prior = (year, quarter), (year, quarter - 1)
        org = current.get("ORG_CODE")
        previous = _issuer(income.get(prior), org)
        amounts = _flows(_INCOME, current, previous, quarter)
        if "revenue" not in amounts or "net_income" not in amounts:
            continue
        # Consolidated total revenue may include a finance subsidiary's
        # interest or fees, which do not belong in industrial gross profit.
        special = ("INTEREST_NI", "FEE_COMMISSION_NI", "EARNED_PREMIUM")
        mixed = any(r.get(k) is not None for r in (current, previous) for k in special)
        if "cost_of_revenue" in amounts and not mixed:
            amounts["gross_profit"] = amounts["revenue"] - amounts["cost_of_revenue"]
        flow = _issuer(cash.get(key), org)
        cash_values = _flows(_CASHFLOW, flow, _issuer(cash.get(prior), org), quarter)
        amounts.update(cash_values)
        derived = list(amounts) if quarter > 1 else (["gross_profit"] if "gross_profit" in amounts else [])
        row = dict(
            period=f"{year}Q{quarter}",
            fiscal_year=year,
            fiscal_quarter=f"Q{quarter}",
            start=f"{year}-{3 * quarter - 2:02d}-01",
            end=f"{year}-{_ENDS[quarter - 1]}",
            currency="CNY",
            derived=derived,
            notes=[],
        )
        # MONETARYFUNDS can include restricted deposits. Only END_CCE is
        # directly comparable to period-end cash and cash equivalents.
        closing_cash = _money(flow.get("END_CCE"))
        if closing_cash is not None:
            amounts["cash"] = closing_cash
        if cash_values or closing_cash is not None:
            row["cash_flow_url"] = cash_url
        statement = _issuer(balance.get(key), org)
        balances = {
            k: value for k, field in _BALANCE.items() if (value := _money(statement.get(field))) is not None
        }
        if all(k in balances for k in ("assets", "liabilities", "equity")):
            gap = balances["assets"] - balances["liabilities"] - balances["equity"]
            if abs(gap) > max(1, abs(balances["assets"]) * Decimal(".0001")):
                balances.clear()
        if balances:
            if statement.get("CASH_DEPOSIT_PBC") is not None:
                balances.pop("monetary_funds", None)
            row["balance_sheet_url"] = balance_url
            amounts.update(balances)
        row.update({k: float(v) for k, v in amounts.items()})
        results.append(row)
    return results, income_url
