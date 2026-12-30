"""Read Stock Analysis standardized quarters, independently of the ticker's trading currency."""

from __future__ import annotations

import math
import re
from datetime import date, timedelta
from typing import Callable
from urllib.parse import urlsplit

from bs4 import BeautifulSoup

_INCOME = {
    "revenue": "revenue",
    "gp": "gross_profit",
    "opinc": "operating_income",
    "netinccmn": "net_income",
    "epsdil": "eps",
    "rnd": "research_development",
    "cor": "cost_of_revenue",
}
_BALANCE = {
    "cashAndInvestments": "liquid_assets",
    "debt": "debt",
    "assets": "assets",
    "liabilities": "liabilities",
    "equity": "equity",
    "inventory": "inventory",
    "cashneq": "cash",
    "assetsc": "current_assets",
    "liabilitiesc": "current_liabilities",
    "currentLiabilities": "current_liabilities",
    "investmentsc": "short_investments",
}
_KEYS = {**_INCOME, **_BALANCE, "ncfo": "operating_cash_flow", "capex": "capex"}
_EXCHANGES = {"HKEX": ("hkg", "HK"), "SHA": ("sha", "SS"), "SHE": ("she", "SZ"), "KRX": ("krx", "KS")}
_MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
_UNITS = {"millions": 1e6, "thousands": 1e3, "billions": 1e9}
_SEGMENTS = {
    "Total VAS": "增值服务",
    "Total Marketing Services": "营销服务",
    "FinTech & Business Services": "金融科技与企业服务",
    "Other Segment": "其他业务",
    "E-Commerce - Alibaba China E-Commerce Group": "中国电商集团电商业务",
    "China Quick Commerce": "中国即时零售",
    "International E-commerce": "国际电商",
    "Global Wholesale": "全球批发",
    "AI Cloud and Compute Services": "AI 云与算力服务",
    "AI Labs and Applications": "AI 实验室与应用",
    "All Other Segment": "其他业务",
    "Unallocated": "未分配",
    "Eliminations": "内部交易抵销",
    "Other": "其他",
    "Smartphones": "智能手机",
    "IoT and Lifestyle Products": "物联网与生活消费品",
    "Internet Services": "互联网服务",
    "Other Related Business": "其他相关业务",
    "New Energy Vehicle (NEV), AI and Other New Initiatives": "新能源汽车、AI 及其他新业务",
    "Core Local Commerce": "核心本地商业",
    "New Initiatives": "新业务",
    "Electronics & Home Appliances": "电子产品及家电",
    "General Merchandise": "日用百货",
    "Marketplace & Marketing": "平台与营销",
    "Logistics & Other Services": "物流及其他服务",
    "Berkshire Hathaway Primary Group": "伯克希尔原保险",
    "Berkshire Hathaway Reinsurance Group": "伯克希尔再保险",
    "Investment Income": "投资收益",
    "GEICO Insurance": "GEICO 保险",
    "BNSF": "BNSF 铁路",
    "BHE": "伯克希尔能源",
    "Manufacturing": "制造业",
    "Service and Retailing": "服务与零售",
    "Device eXperience (DX)": "终端体验",
    "Device Solutions (DS)": "设备解决方案",
    "Samsung Display (SDC)": "三星显示",
    "Harman": "哈曼",
}


def market_url(company: dict) -> str:
    ticker = company["ticker"].upper()
    market = company["market"]
    if market == "BSE":
        raise ValueError("此数据源未提供北交所单季报表，请使用其他来源或导入 CSV。")
    if market in _EXCHANGES:
        exchange, suffix = _EXCHANGES[market]
        if market == "KRX" and ticker == "SSNLF":
            ticker = "005930"
        code, _, actual = ticker.partition(".")
        if (actual and actual != suffix) or not re.fullmatch(r"[0-9]{1,6}", code):
            raise ValueError("证券代码与交易所不匹配。")
        if market == "HKEX":
            if len(code) > 5:
                raise ValueError("港股代码最多五位。")
            code = str(int(code)).zfill(4)
        elif len(code) != 6:
            raise ValueError("证券代码应为六位数字。")
        route = f"quote/{exchange}/{code}"
    elif market == "SEC" and re.fullmatch(r"[A-Z0-9]+(?:[.-][A-Z0-9]+)*", ticker):
        # BRK-B redirects to BRK.B, and the caller intentionally does not follow redirects.
        route = "stocks/" + ticker.lower().replace("-", ".")
    else:
        raise ValueError("证券代码无效，请重新选择。")
    return "https://stockanalysis.com/" + route + "/financials/?p=quarterly"


def _symbol(url):
    parts = urlsplit(url)
    path = re.fullmatch(
        r"/(?:stocks/([a-z0-9]+(?:[.-][a-z0-9]+)*)|quote/(hkg|sha|she|krx)/([0-9]{4,6}))"
        r"/financials/(?:(?:balance-sheet|income-statement)/)?",
        parts.path,
        re.I,
    )
    if (
        not path
        or parts.scheme != "https"
        or parts.netloc != "stockanalysis.com"
        or parts.query != "p=quarterly"
        or parts.fragment
    ):
        raise ValueError("不是标准化季度报表地址。")
    return (path[1] or f"{path[2]}:{path[3]}").upper().replace("-", ".")


def _metadata(doc, url):
    symbol = _symbol(url)
    title = doc.title.get_text(strip=True) if doc.title else ""
    symbols = re.findall(r"\(([A-Z0-9.:-]+)\)", title.upper())
    canonical = doc.select_one('link[rel="canonical"][href]')
    if symbol not in [s.replace("-", ".") for s in symbols] or (
        canonical and urlsplit(canonical["href"]).path != urlsplit(url).path
    ):
        raise ValueError("未能核实财务表中的交易所与证券代码。")
    # HKG:0700 trades in HKD but presents its accounts in CNY.
    units = set(
        re.findall(r"Financials in (millions|thousands|billions) ([A-Z]{3})\b", doc.get_text(" ", strip=True))
    )
    if len(units) != 1:
        raise ValueError("报表金额单位或币种缺失、冲突。")
    unit, currency = units.pop()
    return symbol, _UNITS[unit], currency


def _number(value):
    value = value.strip().replace("−", "-")
    if not re.fullmatch(r"[+-]?(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d+)?", value):
        return None
    n = float(value.replace(",", ""))
    return n if math.isfinite(n) and abs(n) < 1e18 else None


def _date(text):
    # The responsive header can contain both "Sep '25" and "Sep 30, 2025".
    m = re.search(r"([A-Z][a-z]{2}) (\d{1,2}), (\d{4})$", text)
    if m and m[1] in _MONTHS:
        try:
            return date(int(m[3]), _MONTHS.index(m[1]) + 1, int(m[2]))
        except ValueError:
            pass
    return None


def _table_rows(table):
    cells = [tr.find_all(["th", "td"]) for tr in table.find_all("tr")]
    if (
        len(cells) < 3
        or not cells[0]
        or cells[0][0].get_text(strip=True) != "Fiscal Quarter"
        or len(cells[1]) != len(cells[0])
        or cells[1][0].get_text(strip=True) != "Period Ending"
    ):
        return
    metrics = {}
    for row in cells[2:]:
        if len(row) != len(cells[0]):
            continue
        ident = row[0] if row[0].has_attr("id") else row[0].find(id=True)
        if not ident or "growth" in ident["id"].lower():
            continue
        label = row[0].select_one(".row-label") or row[0]
        metrics[ident["id"]] = (label.get_text(" ", strip=True), row)
    section = table.find_parent("section")
    heading = section.find("h2") if section else None
    mix = (
        heading.get_text(strip=True) == "Revenue by Segment"
        if heading
        else not set(metrics).intersection(_KEYS) and any(k.endswith("_revenue") for k in metrics)
    )
    for i, cell in enumerate(cells[1][1:], 1):
        end = _date(cell.get_text(strip=True))
        # Some issuers display H1/H2 even on the quarterly tab. Never divide or interpolate.
        fiscal = re.fullmatch(r"(Q[1-4]) (\d{4})", cells[0][i].get_text(strip=True))
        if not end or not fiscal or end > date.today() or abs(int(fiscal[2]) - end.year) > 1:
            continue
        values = {}
        segments = {}
        for key, (label, row) in metrics.items():
            value = _number(row[i].get_text(strip=True))
            if value is None:
                continue
            if key in _KEYS:
                values[_KEYS[key]] = abs(value) if key == "capex" else value
            elif mix and key not in {"total", "revenue_total", "total_revenue"} and label:
                segments[_SEGMENTS.get(label, label)] = value
        if values or segments:
            yield end, int(fiscal[2]), fiscal[1], values, segments


def _read_quarters(html, url):
    doc = BeautifulSoup(html, "html.parser")
    symbol, scale, currency = _metadata(doc, url)
    data = {}
    for table in doc.find_all("table"):
        for end, year, quarter, values, segments in _table_rows(table):
            row = data.setdefault(
                end,
                dict(
                    end=end.isoformat(),
                    fiscal_year=year,
                    fiscal_quarter=quarter,
                    market_symbol=symbol,
                    currency=currency,
                    derived=[],
                    notes=[],
                ),
            )
            if (row["fiscal_year"], row["fiscal_quarter"]) != (year, quarter):
                raise ValueError("同一结算日出现互相冲突的财季。")
            for key, value in values.items():
                amount = value if key == "eps" else value * scale
                if key in row and row[key] != amount:
                    raise ValueError("同一财季出现互相冲突的数值。")
                row[key] = amount
            if len(segments) >= 2:
                row["segments"] = {k: v * scale for k, v in segments.items()}
    return data


def parse_tables(html: str, url: str) -> list[dict]:
    data = _read_quarters(html, url)
    results = []
    previous = None
    for end, row in sorted(data.items()):
        revenue = row.get("revenue")
        if revenue is None or row.get("net_income") is None:
            continue
        fiscal = row["fiscal_year"] * 4 + int(row["fiscal_quarter"][-1])
        # Prefer actual adjacent fiscal boundaries, including 53-week years.
        center = end - timedelta(days=45)
        if previous and previous[0] + 1 == fiscal:
            days = (end - previous[1]).days
            if not 70 <= days <= 119:
                raise ValueError("相邻财季的结算日期不符合单季长度。")
            start = previous[1] + timedelta(days=1)
            row["start"] = start.isoformat()
            center = start + (end - start) // 2
        else:
            row["notes"].append("未取得上一财季期末，按本季期末前 45 天估算季度中点。")
        row["period"] = f"{center.year}Q{(center.month - 1) // 3 + 1}"
        previous = fiscal, end
        segments = row.pop("segments", {})
        if segments and revenue > 0 and abs(sum(segments.values()) - revenue) <= revenue * 0.002:
            # Negative eliminations reconcile to consolidated revenue but cannot form a pie.
            row["segments" if min(segments.values()) >= 0 else "segment_reconciliation"] = segments
        results.append(row)
    return results


def _consistent(row, extra):
    if any(
        row.get(k) != extra.get(k)
        for k in ("end", "market_symbol", "currency", "fiscal_year", "fiscal_quarter")
    ):
        return False
    for key in ("revenue", "net_income", "debt"):
        if key in extra and row.get(key) is not None:
            if not math.isclose(extra[key], row[key], rel_tol=0.002, abs_tol=1):
                return False
    if {"assets", "liabilities", "equity"} <= extra.keys():
        if not math.isclose(
            extra["assets"], extra["liabilities"] + extra["equity"], rel_tol=0.002, abs_tol=1
        ):
            return False
    return True


def enrich_market_rows(rows: list[dict], url: str, fetch: Callable[[str], str]) -> list[dict]:
    """Fill missing fields from at most two more quarterly statements, preserving the overview."""
    if not rows or not url.endswith("/financials/?p=quarterly"):
        return rows
    try:
        symbol = _symbol(url)
    except ValueError:
        return rows
    if not all(r.get("market_symbol") == symbol for r in rows):
        return rows
    result = [dict(row) for row in rows]
    for page, keys in (("balance-sheet", _BALANCE), ("income-statement", _INCOME)):
        source = url.split("?", 1)[0] + page + "/?p=quarterly"
        try:
            extras = {r["end"]: r for r in _read_quarters(fetch(source), source).values()}
        except Exception:
            # The overview remains a valid report if one optional page is unavailable.
            continue
        for row in result:
            extra = extras.get(row["end"])
            if not extra or not _consistent(row, extra):
                continue
            new = {k: extra[k] for k in keys.values() if row.get(k) is None and k in extra}
            if new:
                row.update(new)
                row[page.replace("-", "_") + "_url"] = source
    return result
