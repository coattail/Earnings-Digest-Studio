"""Build attributable single-quarter rows from a SEC Companyfacts response.

All monetary values stay in the XBRL unit (e.g. USD, not millions). A row
never crosses currencies, taxonomies or reporting boundaries. The fiscal
labels on prior-year comparatives describe the *filing*, not the fact.
"""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from datetime import date, timedelta
from typing import Any, Optional

# Order expresses economic scope. E.g. sales to customers may represent only
# part of consolidated revenue, especially for banks and insurers.
_FLOWS = {
    "revenue": (
        "RevenuesNetOfInterestExpense",
        "Revenues",
        "Revenue",
        "SalesRevenueNet",
        "RevenueFromContractWithCustomerExcludingAssessedTax",
        "RevenueFromContractWithCustomerIncludingAssessedTax",
        "RevenueFromContractsWithCustomers",
    ),
    "net_interest_income": ("InterestIncomeExpenseNet", "NetInterestIncome"),
    "noninterest_income": ("NoninterestIncome", "NonInterestIncome"),
    "gross_profit": ("GrossProfit",),
    "cost_of_revenue": ("CostOfRevenue", "CostOfGoodsAndServicesSold", "CostOfSales"),
    "operating_income": ("OperatingIncomeLoss", "ProfitLossFromOperatingActivities"),
    "_goods_sales": ("SalesRevenueGoodsNet",),
    "_goods_cost": ("CostOfGoodsSold",),
    "_costs_and_expenses": ("CostsAndExpenses",),
    "net_income": ("NetIncomeLoss", "ProfitLossAttributableToOwnersOfParent", "ProfitLoss"),
    "eps": ("EarningsPerShareDiluted", "DilutedEarningsLossPerShare", "EarningsPerShareBasicAndDiluted"),
    "research_development": ("ResearchAndDevelopmentExpense",),
    "operating_cash_flow": (
        "NetCashProvidedByUsedInOperatingActivities",
        "CashFlowsFromUsedInOperatingActivities",
    ),
    "capex": (
        "PaymentsToAcquirePropertyPlantAndEquipment",
        "PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities",
        "PaymentsToAcquireProductiveAssets",
    ),
    "buybacks": ("PaymentsForRepurchaseOfCommonStock", "PaymentsForRepurchaseOfEquity"),
    "dividends": (
        "PaymentsOfDividends",
        "PaymentsOfDividendsCommonStock",
        "DividendsPaidClassifiedAsFinancingActivities",
    ),
}
_BALANCES = {
    "cash": ("CashAndCashEquivalentsAtCarryingValue", "CashAndCashEquivalents"),
    "short_investments": ("ShortTermInvestments", "MarketableSecuritiesCurrent"),
    "inventory": ("InventoryNet", "Inventories"),
    "assets": ("Assets",),
    "liabilities": ("Liabilities",),
    "current_assets": ("AssetsCurrent", "CurrentAssets"),
    "current_liabilities": ("LiabilitiesCurrent", "CurrentLiabilities"),
    "equity": (
        "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
        "Equity",
        "StockholdersEquity",
        "EquityAttributableToOwnersOfParent",
    ),
    "debt": ("ShortTermAndLongTermDebtTotal", "Borrowings"),
    "_debt_current": ("DebtCurrent", "CurrentBorrowings"),
    "_debt_noncurrent": ("LongTermDebtNoncurrent", "NoncurrentBorrowings"),
    "_maturing": ("LongTermDebtCurrent",),
    "_short_debt": ("ShortTermBorrowings", "ShortTermDebtCurrent"),
    "_liquid": ("CashCashEquivalentsAndShortTermInvestments",),
}
_FORMS = {"10-Q", "10-K", "6-K", "8-K", "20-F", "40-F", "10-QT", "10-KT"}
_ONE_DAY = timedelta(days=1)
_DAY_RANGES = ((70, 119), (150, 210), (230, 303), (335, 395))


@dataclass(frozen=True)
class _Fact:
    start: Optional[date]
    end: date
    value: float
    concept: str
    source: dict[str, Any]
    accessions: tuple[str, ...]
    derived: bool = False
    comparative_conflict: bool = False

    def rank(self) -> tuple:
        # Use actual period filings and amendments before later comparative
        # columns. Those can change FP/FY, include recasts or split-adjust EPS.
        form = self.source.get("form", "").partition("/")[0]
        filed = self.source.get("filed", "")
        lag = (date.fromisoformat(filed) - self.end).days if filed else 0
        # If only comparative statements exist, use the nearest one. An
        # older 9M column subtracted from a much later recast FY is invalid.
        return (
            lag <= 120,
            -lag if lag > 120 else 0,
            form in {"10-Q", "10-QT"},
            form not in {"6-K", "8-K"},
            lag,
        )


def _read_fact(raw: dict, tag: str, balance: bool) -> Optional[_Fact]:
    if not isinstance(raw, dict):
        return None
    form = raw.get("form", "")
    if not isinstance(form, str) or (form and form.partition("/")[0] not in _FORMS):
        return None
    value = raw.get("val")
    if type(value) not in (int, float) or not -(10**30) < value < 10**30:
        return None
    try:
        end = date.fromisoformat(raw["end"])
        start = date.fromisoformat(raw["start"]) if raw.get("start") else None
        if "filed" in raw and date.fromisoformat(raw["filed"]) < end:
            return None
    except (KeyError, ValueError, TypeError):
        return None
    if balance != (start is None):
        return None
    accession = str(raw.get("accn") or "")
    return _Fact(start, end, value, tag, raw, (accession,) if accession else ())


def _duration(start: date, end: date) -> int:
    days = (end - start).days + 1
    return next((i for i, (low, high) in enumerate(_DAY_RANGES, 1) if low <= days <= high), 0)


def _prefixes(by_start: dict, start: date, end: date, count: int):
    """Yield exact, contiguous partitions ending one quarter before end.

    Prefer YTD subtraction. If Q3 YTD is missing, FY - H1 - Q3 or
    FY - Q1 - Q2 - Q3 are also valid. Skipped quarters never count as zero.
    """
    for fact in by_start.get(start, ()):
        n = _duration(start, fact.end)
        if not 0 < n < count:
            continue
        if n == count - 1:
            if _duration(fact.end + _ONE_DAY, end) == 1:
                yield [fact]
        else:
            for rest in _prefixes(by_start, fact.end + _ONE_DAY, end, count - n):
                yield [fact, *rest]


def _combine(first: _Fact, others: list[_Fact], sign: int) -> _Fact:
    accessions = tuple(dict.fromkeys(a for item in [first, *others] for a in item.accessions))
    return replace(
        first,
        value=first.value + sign * sum(item.value for item in others),
        accessions=accessions,
        derived=True,
    )


def _single_quarters(facts: list[_Fact], additive: bool):
    by_start = defaultdict(list)
    direct = {}
    for fact in facts:
        by_start[fact.start].append(fact)
        if _duration(fact.start, fact.end) == 1:
            direct[fact.end] = fact
            yield fact
    if not additive:  # Per-share data cannot be differenced, even within a fiscal year.
        return
    for items in by_start.values():
        items.sort(key=lambda x: x.end, reverse=True)
    for fact in facts:
        count = _duration(fact.start, fact.end)
        reported = direct.get(fact.end)
        if count < 2 or (reported and (reported.rank()[0] or not fact.rank()[0])):
            continue
        # A 10-Q may also include trailing twelve months (not fiscal YTD).
        fp = fact.source.get("fp")
        if fp in ("Q1", "Q2", "Q3") and count != int(fp[-1]):
            continue
        previous = next(_prefixes(by_start, fact.start, fact.end, count), None)
        if previous:
            part = _combine(fact, previous, -1)
            if reported:
                # A later comparative may be restated. Only replace it when
                # the original filings establish a materially different value.
                # Keep the stand-alone column for normal rounding differences.
                if not all(item.rank()[0] for item in previous):
                    continue
                if abs(part.value - reported.value) <= max(1, abs(reported.value) * 0.02):
                    continue
            yield replace(part, start=previous[-1].end + _ONE_DAY, comparative_conflict=reported is not None)


def _misdated_quarter_columns(concepts: dict) -> set[tuple[str, date]]:
    """Reject a mislabeled quarterly column, retaining its annual total.

    Some older 10-Ks repeat the previous year's Q4 under the current date.
    Require both FY minus 9M *and* a second filing to contradict that label.
    This also avoids accepting the associated stale per-share and profit data.
    """
    rejected = set()
    for tag in _FLOWS["revenue"]:
        for values in _units(concepts, tag).values():
            if not isinstance(values, list):
                continue
            annual = []
            ytd = defaultdict(list)
            direct = defaultdict(list)
            for raw in values:
                fact = _read_fact(raw, tag, False)
                if not fact or not fact.accessions:
                    continue
                n = _duration(fact.start, fact.end)
                if n == 4 and fact.source.get("form") == "10-K" and fact.rank()[0]:
                    annual.append(fact)
                elif n == 3 and fact.rank()[0]:
                    ytd[fact.start].append(fact)
                elif n == 1:
                    direct[fact.start, fact.end].append(fact)
            for full in annual:
                for prior in ytd[full.start]:
                    candidates = direct[prior.end + _ONE_DAY, full.end]
                    implied = full.value - prior.value
                    tolerance = max(1, abs(implied) * 0.001)
                    if any(
                        f.accessions == full.accessions and abs(f.value - implied) > 20 * tolerance
                        for f in candidates
                    ):
                        if any(
                            f.accessions != full.accessions and abs(f.value - implied) <= tolerance
                            for f in candidates
                        ):
                            rejected.add((full.accessions[0], full.end))
    return rejected


def _period(start: date, end: date) -> str:
    # The midpoint identifies the calendar quarter with the most overlap,
    # including 52/53-week fiscal years ending in early January/February.
    midpoint = start + (end - start) // 2
    return f"{midpoint.year}Q{(midpoint.month - 1) // 3 + 1}"


def _complete(items: dict[str, _Fact]) -> list[str]:
    notes = []
    if any(items[k].comparative_conflict for k in ("revenue", "net_income") if k in items):
        notes.append("后续文件中的同期比较值与当期累计数据有差异，单季数采用当期披露的累计差额。")
        if "eps" in items and not items["eps"].rank()[0]:
            items.pop("eps")  # The only available EPS may be on the later basis.

    def reconciles(total: str, first: str, second: str) -> bool:
        if not all(k in items for k in (total, first, second)):
            return False
        amount = items[total].value
        return abs(amount - items[first].value - items[second].value) <= abs(amount) * 0.001

    # Goods revenue alone can be a partial product line. Older filings
    # sometimes use it for total sales. Verify against consolidated profit.
    if "revenue" not in items and reconciles("_goods_sales", "gross_profit", "_goods_cost"):
        items["revenue"] = items["_goods_sales"]
        items["cost_of_revenue"] = items["_goods_cost"]
    revenue = items.get("revenue")
    contracted = revenue and "Contract" in revenue.concept
    # Payment networks and other non-banks may report interest in the
    # nonoperating section. Keep verified operating revenue in that case.
    if (
        "noninterest_income" not in items
        and "net_interest_income" in items
        and reconciles("revenue", "operating_income", "_costs_and_expenses")
    ):
        items.pop("net_interest_income")
    if "net_interest_income" in items and (not revenue or contracted):
        # A bank's ASC 606 fees alone are not its total revenue.
        items.pop("revenue", None)
        if "noninterest_income" in items:
            items["revenue"] = _combine(items["net_interest_income"], [items["noninterest_income"]], 1)
            items["revenue"] = replace(
                items["revenue"],
                concept=f"{items['net_interest_income'].concept} + {items['noninterest_income'].concept}",
            )
            notes.append("银行营收按净利息收入与非利息收入合计。")
    if "net_interest_income" not in items and "revenue" in items:
        for key, other in (("gross_profit", "cost_of_revenue"), ("cost_of_revenue", "gross_profit")):
            if key not in items and other in items:
                result = _combine(items["revenue"], [items[other]], -1)
                items[key] = replace(result, concept=f"{result.concept} - {items[other].concept}")
    if "short_investments" not in items and "_liquid" in items and "cash" in items:
        investments = _combine(items["_liquid"], [items["cash"]], -1)
        if investments.value >= 0:
            items["short_investments"] = replace(
                investments, concept=f"{investments.concept} - {items['cash'].concept}"
            )
    if "debt" not in items and "_debt_noncurrent" in items:
        # DebtCurrent already includes the current maturities of long-term debt.
        # Don't substitute a missing component with zero.
        parts = ["_debt_current"] if "_debt_current" in items else ["_maturing", "_short_debt"]
        if all(key in items for key in parts):
            components = [items[key] for key in ["_debt_noncurrent", *parts]]
            total = _combine(components[0], components[1:], 1)
            items["debt"] = replace(total, concept=" + ".join(part.concept for part in components))
    return notes


def _make_row(
    taxonomy: str, currency: str, start: date, end: date, items: dict[str, _Fact]
) -> Optional[dict]:
    notes = _complete(items)
    anchor = items.get("revenue") or items.get("net_income") or items.get("operating_cash_flow")
    if not anchor:
        return None
    source = anchor.source
    filed = source.get("filed", "")
    fiscal = str(source.get("fp") or "")
    year = str(source.get("fy") or "")
    if filed and (date.fromisoformat(filed) - end).days > 120:
        fiscal, year = "", ""
    if fiscal == "FY" and (anchor.derived or source.get("form", "").startswith("10-K")):
        fiscal = "Q4"
    row = {
        "period": _period(start, end),
        "start": start.isoformat(),
        "end": end.isoformat(),
        "fiscal_year": int(year) if re.fullmatch(r"[0-9]{4}", year) else None,
        "fiscal_quarter": fiscal if fiscal in ("Q1", "Q2", "Q3", "Q4") else "",
        "currency": currency,
        "taxonomy": taxonomy,
        "accession": str(source.get("accn") or ""),
        "filed": filed,
        "form": source.get("form", ""),
        "derived": [],
        "sources": {},
        "concepts": {},
        "notes": notes,
    }
    for key in (*_FLOWS, *_BALANCES):
        if key.startswith("_"):
            continue
        fact = items.get(key)
        row[key] = None
        if fact:
            row[key] = abs(fact.value) if key in ("capex", "buybacks", "dividends") else fact.value
            row["sources"][key] = list(fact.accessions)
            row["concepts"][key] = fact.concept
            if fact.derived:
                row["derived"].append(key)
    return row


def _units(concepts: dict, tag: str) -> dict:
    obj = concepts.get(tag)
    units = obj.get("units") if isinstance(obj, dict) else None
    return units if isinstance(units, dict) else {}


def _rows(concepts: dict, taxonomy: str):
    flows = defaultdict(dict)
    balances = defaultdict(dict)
    rejected = _misdated_quarter_columns(concepts)
    for key, tags in {**_FLOWS, **_BALANCES}.items():
        balance = key in _BALANCES
        for tag in tags:
            for unit, values in _units(concepts, tag).items():
                pattern = r"([A-Z]{3})(?:/|-per-)shares" if key == "eps" else r"([A-Z]{3})"
                match = re.fullmatch(pattern, str(unit))
                if not match or not isinstance(values, list):
                    continue
                currency = match.group(1)
                best = {}
                for raw in values:
                    fact = _read_fact(raw, tag, balance)
                    if fact:
                        if (
                            rejected
                            and fact.start
                            and _duration(fact.start, fact.end) == 1
                            and (raw.get("accn"), fact.end) in rejected
                        ):
                            continue
                        current = best.get((fact.start, fact.end))
                        if current is None or fact.rank() > current.rank():
                            best[fact.start, fact.end] = fact
                if balance:
                    for fact in best.values():
                        _add(balances[currency, fact.end], key, fact)
                else:
                    for fact in _single_quarters(list(best.values()), key != "eps"):
                        _add(flows[currency, fact.start, fact.end], key, fact)

    for (currency, start, end), items in flows.items():
        if not (
            {"revenue", "net_income", "operating_cash_flow"} & items.keys()
            or {"net_interest_income", "noninterest_income"} <= items.keys()
        ):
            continue
        items.update(balances.get((currency, end), {}))
        row = _make_row(taxonomy, currency, start, end, items)
        if row:
            if any(ending == end for _, ending in rejected):
                row["notes"].append("原年报季度列与全年减前三季不符，改用其他申报文件中可对照的季度数据。")
            yield row


def _add(items: dict, key: str, candidate: _Fact) -> None:
    """Preserve concept precedence unless it is just a comparative column."""
    current = items.get(key)
    if not current or (not current.rank()[0] and candidate.rank()[0]):
        items[key] = candidate


def extract_quarters(facts: dict, *, include_cash_only: bool = False) -> list[dict]:
    """Return sorted calendar-quarter rows, with None for missing metrics.

    sources[key] records every contributing SEC accession, in calculation
    order. derived lists computed metrics (YTD differences or arithmetic).
    Annual-only issuers have no entries; no annual figure is prorated.
    """
    taxonomies = facts.get("facts") if isinstance(facts, dict) else None
    if not isinstance(taxonomies, dict):
        return []
    candidates = [
        row
        for taxonomy in ("us-gaap", "ifrs-full")
        if isinstance(taxonomies.get(taxonomy), dict)
        for row in _rows(taxonomies[taxonomy], taxonomy)
        if include_cash_only or row["revenue"] is not None or row["net_income"] is not None
    ]
    frequency = Counter(row["currency"] for row in candidates)

    def score(row):
        core = int(row["revenue"] is not None) + int(row["net_income"] is not None)
        return (core, frequency[row["currency"]], len(row["sources"]), row["filed"])

    selected = {}
    for row in candidates:
        period = row["period"]
        if period not in selected or score(row) > score(selected[period]):
            selected[period] = row
    return [selected[p] for p in sorted(selected)]
