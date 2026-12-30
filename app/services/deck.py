"""Financial analysis and presentation model. Every statement is computed from selected rows."""

from __future__ import annotations

import re
from datetime import date

from jinja2 import Environment, FileSystemLoader, StrictUndefined, select_autoescape

from ..config import STATIC_DIR, TEMPLATES_DIR
from .deck_charts import NEGATIVE, PALETTE, POSITIVE, cover_chart, trend, waterfall
from .deck_theme import identify, tokens

LABEL = {
    "revenue": "营业收入",
    "net_income": "净利润",
    "eps": "稀释每股收益",
    "gross_profit": "毛利润",
    "gross_margin": "毛利率",
    "operating_income": "营业利润",
    "operating_margin": "营业利润率",
    "net_margin": "净利率",
    "operating_cash_flow": "经营现金流",
    "capex": "资本支出",
    "fcf": "自由现金流",
    "conversion": "经营现金流 / 净利润",
    "fcf_margin": "自由现金流率",
    "monetary_funds": "货币资金",
    "cash": "现金及等价物",
    "liquid_assets": "现金及投资",
    "debt": "有息债务",
    "short_investments": "短期投资",
    "assets": "总资产",
    "liabilities": "总负债",
    "equity": "股东权益",
    "inventory": "存货",
    "current_assets": "流动资产",
    "current_liabilities": "流动负债",
    "research_development": "研发费用",
    "cost_of_revenue": "营业成本",
    "buybacks": "股份回购",
    "dividends": "现金分红",
    "return_cash": "回购及分红",
    "rnd_ratio": "研发费用率",
    "leverage": "资产负债率",
    "capex_ratio": "资本支出率",
    "revenue_yoy": "营收同比",
    "revenue_qoq": "营收环比",
    "ttm_revenue": "近四季营收",
    "ttm_net_income": "近四季净利润",
    "ttm_fcf": "近四季自由现金流",
    "net_interest_income": "净利息收入",
    "noninterest_income": "非利息收入",
}
EASTMONEY = {
    "东方财富": (
        "营业总收入",
        "取营业总收入与归属于母公司股东的净利润。除第一季度外，流量项目用同一财年的本期累计数减上一期累计数。",
    ),
    "东方财富（港股）": (
        "营运收入",
        "取营运收入（金融公司取经营收入总额）和股东应占溢利，按利润表披露币种列示。除第一财季外，流量项目按同一财年相邻两期累计数之差计算。",
    ),
    "东方财富（美股）": (
        "营业收入",
        "取单季营业收入（金融公司取收入总额）及归母净利润。资产负债项目为期末余额，金额按财报币种列示。",
    ),
}
SEGMENTS = {
    "Data Center": "数据中心",
    "Gaming": "游戏",
    "Professional Visualization": "专业可视化",
    "Automotive": "汽车",
    "OEM and Other": "OEM 及其他",
    "Services": "服务",
    "Wearables, Home and Accessories": "可穿戴设备、家居及配件",
    "Productivity and Business Processes": "生产力与业务流程",
    "Intelligent Cloud": "智能云",
    "More Personal Computing": "个人计算",
    "North America": "北美",
    "International": "国际",
    "Energy Generation and Storage": "能源生产与储存",
    "Services and Other": "服务及其他",
    "Family of Apps": "应用家族",
    "Total VAS": "增值服务",
    "Total Marketing Services": "营销服务",
    "FinTech & Business Services": "金融科技与企业服务",
    "Other Segment": "其他业务",
    "UCAN": "美国和加拿大",
    "EMEA": "欧洲、中东和非洲",
    "LATAM": "拉丁美洲",
    "APAC": "亚太地区",
}
PERCENT = {
    "gross_margin",
    "operating_margin",
    "net_margin",
    "fcf_margin",
    "conversion",
    "rnd_ratio",
    "leverage",
    "capex_ratio",
    "revenue_yoy",
    "revenue_qoq",
}
ENV = Environment(
    loader=FileSystemLoader(str(TEMPLATES_DIR)),
    autoescape=select_autoescape(["html"]),
    undefined=StrictUndefined,
)


def shift(period, quarters):
    y, q = divmod(int(period[:4]) * 4 + int(period[-1]) - 1 + quarters, 4)
    return f"{y}Q{q + 1}"


def ratio(n, d):
    if n is None or d is None or d <= 0:
        return None
    return n / d * 100


def change(a, b):
    return ratio(a - b, b) if a is not None and b is not None and a >= 0 else None


def delta(a, b):
    return a - b if a is not None and b is not None else None


def num(v, precision=2, signed=False):
    if v is None:
        return "—"
    sign = "+" if signed and v > 0 else ""
    if 0 < abs(v) < 0.5 * 10**-precision and precision == 1:
        return sign + f"{v:.3f}" if abs(v) >= 0.0005 else "≈0.0"
    if abs(v) >= 1e7 or 0 < abs(v) < 0.5 * 10**-precision:
        return sign + f"{v:.2e}"
    return sign + f"{v:,.{precision}f}"


def pct(v, signed=False):
    return "—" if v is None else num(v, 1, signed) + "%"


def comparable(row, past, n):
    if not past or row["currency"] != past["currency"]:
        return False
    if row.get("fiscal_quarter") and past.get("fiscal_quarter"):
        if (int(row["fiscal_quarter"][-1]) - int(past["fiscal_quarter"][-1]) - n) % 4:
            return False
    if row.get("end") and past.get("end"):
        days = (date.fromisoformat(row["end"]) - date.fromisoformat(past["end"])).days
        if abs(days - 91.31 * n) > 16:
            return False
    return True


def analyze(rows):
    by_period = {r["period"]: dict(r) for r in rows}
    for period in sorted(by_period):
        r = by_period[period]
        r["fcf"] = delta(r.get("operating_cash_flow"), r.get("capex"))
        if all(r.get(k) is not None for k in ["buybacks", "dividends"]):
            r["return_cash"] = r["buybacks"] + r["dividends"]
        for key, src in [
            ("gross_margin", "gross_profit"),
            ("operating_margin", "operating_income"),
            ("net_margin", "net_income"),
            ("fcf_margin", "fcf"),
            ("capex_ratio", "capex"),
            ("rnd_ratio", "research_development"),
        ]:
            r[key] = ratio(r.get(src), r["revenue"])
        r["conversion"] = ratio(r.get("operating_cash_flow"), r["net_income"])
        r["leverage"] = ratio(r.get("liabilities"), r.get("assets"))
        for n, name in [(4, "yoy"), (1, "qoq")]:
            past = by_period.get(shift(period, -n))
            r["revenue_" + name] = change(r["revenue"], past["revenue"]) if comparable(r, past, n) else None
        window = [by_period.get(shift(period, -n)) for n in range(4)]
        if all(comparable(r, p, n) for n, p in enumerate(window)):
            for key in ("revenue", "net_income", "fcf"):
                if all(p.get(key) is not None for p in window):
                    r["ttm_" + key] = sum(p[key] for p in window)
    return by_period


def _links(series, cur, history):
    links = []

    def add(label, url, note):
        if not url or url.startswith("https://"):
            links.append(dict(label=label, url=url, note=note))

    if series["source"] == "SEC Companyfacts":
        cik = int(series["company"]["cik"])
        for accession in dict.fromkeys(
            [cur.get("accession")] + [a for items in cur.get("sources", {}).values() for a in items]
        ):
            if not accession or not re.fullmatch(r"\d{10}-\d{2}-\d{6}", accession):
                continue
            url = f"https://www.sec.gov/Archives/edgar/data/{cik}/{accession.replace('-', '')}/{accession}-index.html"
            add(f"{cur['form']}  ·  {cur['filed']}" if not links else "补充申报文件", url, accession)
        if cur.get("release"):
            add("公司业绩公告", cur["release"]["url"], cur["release"]["date"] + "  ·  业务拆分及补充披露")
        add("SEC Companyfacts", series["url"], f"CIK {cik:010d}  ·  XBRL 历史财务数据")
        if cur.get("segment_url") and not cur.get("release"):
            add("业务收入明细", cur["segment_url"], "公司申报文件")
    elif series["source"] in EASTMONEY:
        revenue_label = EASTMONEY[series["source"]][0]
        unit = "人民币元" if series["source"] == "东方财富" else cur["currency"]
        add(series["source"] + " · 利润表", series["url"], f"{revenue_label}及归母净利润，{unit}")
    elif series["url"]:
        add("Stock Analysis", series["url"], "标准化单季报表，金额按页面披露精度换算")
    else:
        add("用户提供的 CSV", "", "本地导入，原始数值未经外部核验")
    for key, label in [
        ("balance_sheet_url", "资产负债表"),
        ("income_statement_url", "利润表明细"),
        ("cash_flow_url", "现金流量表"),
    ]:
        if cur.get(key):
            add(label, cur[key], series["source"] + " · " + cur["end"])
    return links


def build_model(series, window=12, brand_color=""):
    by = analyze(series["rows"])
    cur = by[max(by)]
    period, company = cur["period"], series["company"]
    brand = identify(company, brand_color)
    history = [by.get(shift(period, i), dict(period=shift(period, i))) for i in range(1 - window, 1)]
    while len(history) > 1 and "revenue" not in history[0]:
        history.pop(0)
    valid = [r for r in history if "revenue" in r]

    def prior(n):
        p = by.get(shift(period, -n))
        return p if comparable(cur, p, n) else {}

    last, prev = prior(4), prior(1)
    rev, inc = cur["revenue"], cur["net_income"]
    scale = 1e8 if abs(rev) >= 1e8 else 1e4 if abs(rev) >= 1e4 else 1
    currency = cur["currency"]
    unit = {1e8: "亿", 1e4: "万", 1: ""}[scale] + {
        "USD": "美元",
        "CNY": "元人民币",
        "HKD": "港元",
        "EUR": "欧元",
        "JPY": "日元",
        "KRW": "韩元",
        "TWD": "新台币",
    }.get(currency, currency)
    bank = bool(
        re.search(
            r"银行|\b(bank|bancorp|bancshares|bankshares|bankcorp|banco)\b",
            company["name"] + " " + company.get("english_name", ""),
            re.I,
        )
        or (cur.get("net_interest_income") and rev > 0 and cur["net_interest_income"] > rev * 0.35)
    )
    labels = dict(LABEL)
    if series["source"] in EASTMONEY:
        labels.update(revenue=EASTMONEY[series["source"]][0], net_income="归母净利润", net_margin="归母净利率")
    if bank:
        for r in by.values():
            for key in ("fcf", "ttm_fcf", "fcf_margin", "conversion"):
                r[key] = None
            if r.get("net_interest_income") is not None and r.get("noninterest_income") is None:
                r["noninterest_income"] = r["revenue"] - r["net_interest_income"]
        labels["noninterest_income"] = "其他收入净额"

    def money(v, sign=False):
        return num(v / scale, 2, sign) if v is not None else "—"

    def val(k, row=cur):
        v = row.get(k)
        if k in PERCENT:
            return pct(v, k.endswith(("_yoy", "_qoq")))
        return num(v) if k == "eps" else money(v)

    def diff(k, old=last):
        a, b = cur.get(k), old.get(k)
        if a is None or b is None:
            return "—"
        if k in PERCENT:
            return num(a - b, 1, True) + " 个百分点"
        if a >= 0 and b > 0:
            return pct(change(a, b), True)
        if a > 0 > b and k in ("net_income", "gross_profit", "operating_income", "eps"):
            return "扭亏"
        if a < 0 < b and k in ("net_income", "gross_profit", "operating_income", "eps"):
            return "转亏"
        if a < 0 and b < 0 and k in ("net_income", "gross_profit", "operating_income", "eps"):
            return "亏损收窄" if a > b else "亏损扩大" if a < b else "持平"
        return "—"

    def item(k, note=""):
        return (labels[k], val(k), note or (f"较上年同期 {diff(k)}" if diff(k) != "—" else ""))

    def table(keys):
        return [
            [labels[k], val(k), val(k, last), diff(k), val(k, prev), diff(k, prev)]
            for k in keys
            if cur.get(k) is not None
        ]

    def yoy(k):
        n = diff(k)
        return ("同比 " + n) if n != "—" else "本季 " + val(k)

    pages = []

    def add(kind, chapter, title, subtitle, **options):
        pages.append(dict(kind=kind, chapter=chapter, title=title, subtitle=subtitle, **options))

    def chart(chapter, title, subtitle, keys, notes, mode="bar", rows=None):
        keys = [k for k in keys if cur.get(k) is not None]
        if not keys:
            return
        use = list(rows or history)
        while len(use) > 1 and not any(use[0].get(k) is not None for k in keys):
            use.pop(0)
        if sum(any(r.get(k) is not None for k in keys) for r in use) < 2:
            return
        percent = keys[0] in PERCENT
        add(
            "graph",
            chapter,
            title,
            subtitle,
            chart=trend(use, keys, 1 if percent else scale, mode),
            legend=[(labels[k], PALETTE[i]) for i, k in enumerate(keys)],
            unit="%" if percent else unit,
            notes=notes,
        )

    def graph(chapter, title, subtitle, steps, values, notes):
        add(
            "graph",
            chapter,
            title,
            subtitle,
            chart=waterfall(steps, values, scale),
            legend=[("增加", POSITIVE), ("减少", NEGATIVE)],
            unit=unit,
            notes=notes,
        )

    fiscal = (
        f"FY{cur['fiscal_year']} {cur['fiscal_quarter']}"
        if cur.get("fiscal_year") and cur.get("fiscal_quarter")
        else ""
    )
    overview = [
        item("revenue"),
        item("net_income"),
        item("net_margin")
        if cur["net_margin"] is not None
        else item("operating_cash_flow")
        if cur.get("operating_cash_flow") is not None
        else ("报表币种", currency, ""),
    ]
    add("cover", "季度业绩报告", company["name"], fiscal, chart=cover_chart(history, scale), metrics=overview)
    headline = f"营收{yoy('revenue')}，净利润{yoy('net_income')}"
    if not last:
        headline = f"本季营收 {money(rev)}，净利润 {money(inc)}" + unit
    briefs = []
    if last and rev > 0 and last["revenue"] > 0:
        volume = (rev - last["revenue"]) * last["net_income"] / last["revenue"]
        profit = inc - last["net_income"] - volume
        earnings_gain = inc - last["net_income"]
        driver = "营收变化" if abs(volume) > abs(profit) else "净利率变化"
        text = (
            f"按上年同季净利率计算，营收变化带来的利润差额为 {money(volume, True)}{unit}。"
            f"净利率从 {val('net_margin', last)} 变为 {val('net_margin')}，贡献 {money(profit, True)}{unit}。"
        )
        briefs.append(
            (
                "利润变动",
                money(earnings_gain, True) + unit,
                driver + "对净利润的影响更大" if abs(volume) != abs(profit) else "两项因素影响相当",
                text,
            )
        )
    mix = cur.get("segments", {})
    if mix and rev > 0:
        main = max(mix, key=mix.get)
        name = SEGMENTS.get(main, main)
        other = rev - mix[main]
        past = last.get("segments", {}).get(main)
        note = f"其余业务合计 {money(other)}{unit}。"
        if past is not None and last["revenue"] > 0:
            note += f"最大业务占比由上年同期的 {pct(ratio(past, last['revenue']))} 变为本季的 {pct(ratio(mix[main], rev))}。"
        briefs.append(
            ("最大业务占比", pct(ratio(mix[main], rev)), f"{name[:18]}收入 {money(mix[main])}{unit}", note)
        )
    elif prev and last and cur.get("revenue_yoy") is not None and prev.get("revenue_yoy") is not None:
        gap = cur["revenue_yoy"] - prev["revenue_yoy"]
        briefs.append(
            (
                "营收同比增速",
                val("revenue_yoy"),
                "同比增速较上季" + ("上升" if gap > 0 else "回落" if gap < 0 else "持平"),
                f"上季同比 {val('revenue_yoy', prev)}，本季同比 {val('revenue_yoy')}。相较上年同期，营收变动 {money(rev - last['revenue'], True)}{unit}。",
            )
        )
    if cur.get("fcf") is not None:
        fcf, ocf = cur["fcf"], cur["operating_cash_flow"]
        if ocf < 0:
            label = "经营活动出现净现金流出"
        else:
            label = "经营现金流" + ("足以覆盖本季资本支出" if fcf >= 0 else "未能覆盖本季资本支出")
        note = f"经营现金流为 {money(ocf)}{unit}，本季资本支出为 {val('capex')}{unit}。"
        if last.get("fcf") is not None:
            note += f"自由现金流较上年同期变动 {money(fcf - last['fcf'], True)}{unit}。"
        briefs.append(("自由现金流", money(fcf) + unit, label, note))
    if len(briefs) >= 2:
        add(
            "brief",
            "本季要点",
            "本季度的主要变化",
            f"数据截至 {cur['end']}。" if cur.get("end") else f"本季为 {period}。",
            briefs=briefs[:3],
        )
    if cur.get("segment_reconciliation"):
        parts = cur["segment_reconciliation"]
        entries = sorted(parts.items(), key=lambda kv: -kv[1])
        positives = [(k, v) for k, v in entries if v >= 0]
        negatives = [(k, v) for k, v in entries if v < 0]
        if len(positives) > 7:
            positives = positives[:6] + [("其余正项", sum(v for k, v in positives[6:]))]
        if len(negatives) > 1:
            negatives = [("负项合计", sum(v for k, v in negatives))]
        amounts = [(SEGMENTS.get(k, k), money(v), pct(ratio(v, rev))) for k, v in positives + negatives]
        add(
            "appendix",
            "业务结构",
            "分部收入与合并调整",
            "各分部按披露口径列示，合并调整可能令分部收入合计高于合并营收。",
            headers=["业务或合并项目", f"金额（{unit}）", "占合并营收"],
            rows=amounts + [("合并营业收入", money(rev), pct(ratio(rev, rev)))],
        )
    summary = "revenue gross_profit operating_income net_income eps net_margin operating_cash_flow capex fcf".split()
    add(
        "table",
        "财务摘要",
        headline,
        f"金额单位为{unit}，每股收益按 {currency} 计。利润率变动以百分点表示。"
        if cur.get("eps") is not None
        else f"金额单位为{unit}。同比和环比分别采用上年同季与上一季度，缺少可比数据时留空。",
        rows=table(summary),
    )
    if len(valid) > 1:
        count = sum(r["revenue"] > rev for r in valid) + 1
        rev_note = f"本季营收在有数据的 {len(valid)} 个季度中排第 {count}。"
        if prev:
            rev_note += "较上季变动 " + money(rev - prev["revenue"], True) + unit + "。"
        notes = [
            item("revenue"),
            (
                "观察期内最高营收",
                money(max(r["revenue"] for r in valid)),
                max(valid, key=lambda r: r["revenue"])["period"],
            ),
        ]
        if last:
            notes.append(
                ("同比增减额", money(rev - last["revenue"], True), f"上年同期 {money(last['revenue'])}")
            )
        chart(
            "营收趋势",
            "营收达到观察期高点" if count == 1 else f"本季营收为 {money(rev)}{unit}",
            rev_note,
            ["revenue"],
            notes,
        )
    if cur["revenue_yoy"] is not None:
        move = delta(cur["revenue_yoy"], prev.get("revenue_yoy"))
        notes = [item("revenue_yoy", f"对比 {last['period']}")]
        if cur["revenue_qoq"] is not None:
            notes.append(item("revenue_qoq", f"对比 {prev['period']}"))
        if move is not None:
            notes.append(("同比增速环比变化", num(move, 1, True) + " 个百分点", "两季同比增速之差"))
        chart(
            "增长节奏",
            f"营收同比 {val('revenue_yoy')}"
            + ("，环比 " + val("revenue_qoq") if prev and cur["revenue_qoq"] is not None else ""),
            "同比能减弱季节性对比较的影响。环比体现相邻两季的变化，需结合旺季与淡季判断。",
            ["revenue_yoy", "revenue_qoq"],
            notes,
            "line",
        )
    segments = cur.get("segments")
    if segments and rev > 0 and len(segments) > 1:
        ordered = sorted(segments.items(), key=lambda t: -t[1])
        if len(ordered) > 6:
            ordered = ordered[:5] + [("其余合计", sum(v for k, v in ordered[5:]))]
        lead, amount = ordered[0]
        caption = f"第一大收入来源占比 {pct(ratio(amount, rev))}，其余业务合计 {money(rev - amount)}{unit}。"
        before = last.get("segments", {})
        if before and lead in before and rev > last["revenue"]:
            caption = f"本季营收同比增加 {money(rev - last['revenue'])}{unit}，第一大业务的增量贡献为 {pct(ratio(amount - before[lead], rev - last['revenue']))}。"
        data = [
            (SEGMENTS.get(k, k), money(v), v / rev * 100, pct(change(v, before.get(k)), True), PALETTE[i])
            for i, (k, v) in enumerate(ordered)
        ]
        add(
            "segments",
            "收入构成",
            f"{data[0][0][:24]}占营收的 {pct(amount / rev * 100)}",
            caption,
            segments=data,
            total=money(rev),
        )
    if cur.get("gross_profit") is not None and cur.get("operating_income") is not None and rev > 0:
        gp, op = cur["gross_profit"], cur["operating_income"]
        coin = {"USD": "美元", "CNY": "元", "HKD": "港元", "JPY": "日元", "EUR": "欧元"}.get(
            currency, currency
        )
        graph(
            "利润表拆解",
            f"每 100 {coin}营收形成 {num(inc / rev * 100, 1)} {coin}净利润"
            if inc >= 0
            else f"每 100 {coin}营收对应 {num(-inc / rev * 100, 1)} {coin}净亏损",
            "从营收到净利润依次列出营业成本、经营费用净影响及营业利润以下各项的净影响。",
            ["营收", "营业成本", "经营费用等", "非经营项及税", "净利润"],
            [rev, gp - rev, op - gp, inc - op, inc],
            [item("gross_profit"), item("operating_income"), item("net_income")],
        )
    margins = [k for k in ["gross_margin", "operating_margin", "net_margin"] if cur.get(k) is not None]
    if margins:
        sub = f"本季净利率为 {val('net_margin')}。"
        if cur.get("gross_margin") is not None and cur.get("operating_margin") is not None:
            sub += f"毛利率与营业利润率相差 {num(cur['gross_margin'] - cur['operating_margin'], 1)} 个百分点，反映期间费用等项目的影响。"
        chart(
            "盈利能力",
            "净利率"
            + ("同比变动 " + diff("net_margin") if diff("net_margin") != "—" else "为 " + val("net_margin")),
            sub,
            margins,
            [item(k) for k in margins],
            "line",
        )
    if last and rev > 0 and last["revenue"] > 0:
        volume = (rev - last["revenue"]) * last["net_income"] / last["revenue"]
        profit = inc - last["net_income"] - volume
        graph(
            "利润变动归因",
            f"净利润同比变动 {money(inc - last['net_income'], True)}{unit}",
            "以去年同期净利率计算营收变化的贡献，再用本季营收计算净利率变化的贡献。两项相加等于净利润变动。",
            ["上年净利润", "营收变化", "净利率变化", "本季净利润"],
            [last["net_income"], volume, profit, inc],
            [
                ("营收变化贡献", money(volume, True), "营收差额 × 上年净利率"),
                ("净利率变化贡献", money(profit, True), "本季营收 × 净利率差额"),
                item("net_income"),
            ],
        )
    if bank and cur.get("net_interest_income") is not None:
        share = ratio(cur["net_interest_income"], rev)
        chart(
            "银行收入构成",
            "净利息收入占总收入的 " + pct(share) if share is not None else "净利息收入的季度变化",
            "其他收入净额按总收入减净利息收入计算。银行经营现金流受存贷款和同业往来影响，不能直接衡量利润的现金转化。",
            ["net_interest_income", "noninterest_income"],
            [item("net_interest_income"), item("noninterest_income"), item("net_income")],
        )
    if not bank and cur.get("operating_cash_flow") is not None:
        ocf = cur["operating_cash_flow"]
        caption = f"经营现金流与净利润相差 {money(ocf - inc, True)}{unit}。非现金损益、应收账款、存货和付款节奏都会影响这一差额。"
        chart(
            "现金转化",
            f"经营现金流为净利润的 {val('conversion')}" if inc > 0 else f"本季经营现金流 {money(ocf)}{unit}",
            caption,
            ["operating_cash_flow", "net_income"],
            [
                item("operating_cash_flow"),
                item("net_income"),
                ("现金流与净利润差额", money(ocf - inc, True), "经营现金流减净利润"),
            ],
        )
    if cur.get("fcf") is not None:
        title = f"扣除资本支出后，自由现金流为 {val('fcf')}{unit}"
        notes = [item("fcf"), item("capex")]
        if cur.get("fcf_margin") is not None:
            notes.append(item("fcf_margin"))
        chart(
            "资本投入",
            title,
            "自由现金流按经营现金流减资本支出计算。租赁本金、并购付款等处理差异可能导致结果与公司自定义口径不同。",
            ["fcf", "capex"],
            notes,
        )

    def overview_table(chapter, title, subtitle, keys):
        rows = table(keys)
        if len(rows) >= 3:
            add("table", chapter, title, subtitle, rows=rows)

    balance = "cash monetary_funds short_investments liquid_assets inventory current_assets current_liabilities assets liabilities equity debt".split()
    available = [k for k in balance if cur.get(k) is not None]
    if "cash" in available and "monetary_funds" in available:
        available.remove("monetary_funds")
    if "cash" in available and "short_investments" in available and "liquid_assets" in available:
        available.remove("liquid_assets")
    if len(available) >= 3:
        caption = "现金与流动资产、债务与负债分别存在包含关系，表中各项不宜直接相加。"
        if cur.get("current_assets") is not None and cur.get("current_liabilities") is not None:
            caption = f"流动资产减流动负债为 {money(cur['current_assets'] - cur['current_liabilities'])}{unit}。流动资产含存货及应收款，实际变现时间不同。"
        overview_table(
            "资产负债表",
            "期末资产负债率为 " + val("leverage") if cur["leverage"] is not None else "资产与负债的季度变化",
            caption,
            available[:9],
        )
    elif cur.get("liquid_assets") is not None and cur.get("debt") is not None:
        chart(
            "流动性",
            "期末现金及投资与债务对比",
            "现金及投资包含不同期限的金融资产，可随时动用的金额还取决于资产期限和受限情况。",
            ["liquid_assets", "debt"],
            [
                item("liquid_assets"),
                item("debt"),
                ("两者差额", money(cur["liquid_assets"] - cur["debt"], True), "现金及投资减有息债务"),
            ],
        )
    if cur.get("return_cash") is not None:
        note = "按现金流量表支付金额合计，未扣除新股发行流入。股份回购金额不能直接反映流通股数的净变化。"
        chart(
            "股东回报",
            f"本季回购与分红合计 {val('return_cash')}{unit}",
            note,
            ["buybacks", "dividends"],
            [item("buybacks"), item("dividends"), item("return_cash")],
        )
    if cur.get("ttm_revenue") is not None:
        ttm = [k for k in ("ttm_revenue", "ttm_net_income", "ttm_fcf") if cur.get(k) is not None]
        chart(
            "滚动四季",
            f"过去一年累计营收 {val('ttm_revenue')}{unit}",
            f"最新四季覆盖 {shift(period, -3)} 至 {period}。每个数据点为当季及此前三个连续季度的总和，缺季不补零。",
            ttm,
            [item(k) for k in ttm],
            "line",
        )
    if cur.get("outlook") and rev > 0:
        target = cur["outlook"]
        add(
            "outlook",
            "管理层展望",
            "下一财季营收指引中值为 " + money(target) + unit,
            "公司发布业绩时给出的展望，不代表后续实际业绩。指引未计入来自中国的数据中心计算收入。",
            midpoint=money(target),
            low=money(target * 0.98),
            high=money(target * 1.02),
            growth=pct(change(target, rev), True),
            risks=[(r["label"], r["note"]) for r in cur["risks"]],
        )
    watch = []
    if rev > 0:
        watch.append(
            (
                "收入基数",
                money(rev) + unit,
                "下季营收高于这一金额才会实现环比增长。"
                + (f"下季同比比较基数为 {money(prior(3)['revenue'])}{unit}。" if prior(3) else ""),
            )
        )
    if cur.get("net_margin") is not None:
        watch.append(
            (
                "净利率敏感度",
                money(rev * 0.01) + unit,
                "若营收保持本季水平，净利率每变动 1 个百分点，净利润将按此金额同向变化。",
            )
        )
    if not bank and cur.get("capex") is not None and cur.get("operating_cash_flow") is not None:
        watch.append(
            (
                "资本支出覆盖",
                val("capex") + unit,
                "若下季资本支出保持不变，经营现金流需要达到这一金额，才能使自由现金流不低于零。",
            )
        )
    if len(watch) >= 2:
        add(
            "watch",
            "下一季观察",
            "哪些变化会影响下一季表现",
            "以下按本季数据做条件测算，未使用分析师预测或市场一致预期。",
            watch=watch,
        )
    columns = [
        "revenue",
        "revenue_yoy",
        "gross_margin",
        "operating_income",
        "net_income",
        "net_margin",
        "operating_cash_flow",
        "fcf",
    ]
    columns = [k for k in columns if any(r.get(k) is not None for r in history)]
    if len(valid) > 1:
        add(
            "appendix",
            "数据附录",
            f"{history[0]['period']} 至 {period} 的单季数据",
            f"共 {len(valid)} 个有效季度。横线表示缺少原始值或可比基数。各项按原始精度计算后独立四舍五入。",
            headers=["自然季度"] + [labels[k] for k in columns],
            rows=[[r["period"]] + [val(k, r) for k in columns] for r in history],
        )
    methods = []
    if cur.get("end"):
        methods.append(
            (
                "期间归属",
                f"报告期末为 {cur['end']}"
                + (f"，对应 {fiscal}" if fiscal else "")
                + "。按报告期中点归入自然季度，非标准财年可能跨年。",
            )
        )
    if cur.get("derived") and series["source"] == "SEC Companyfacts":
        derived_labels = [labels[k] for k in cur["derived"] if k in labels]
        methods.append(
            (
                "差额与合计",
                "、".join(derived_labels[:5])
                + ("等" if len(derived_labels) > 5 else "")
                + "由累计额相减或相关报表项目加减得出。每股收益不做差额推算。",
            )
        )
    if series["source"] == "Stock Analysis":
        methods.append(
            (
                "标准化口径",
                "采用公开季度表中的标准化净利润与营业利润。报表分类及四舍五入可能造成其与公司原始公告存在差异。",
            )
        )
    if series["source"] in EASTMONEY:
        methods.append(("财务口径", EASTMONEY[series["source"]][1]))
    if series["source"] == "用户导入":
        methods.append(
            ("输入口径", "采用导入文件标注的季度和币种。每行应为单季金额，资产负债项目为该季期末余额。")
        )
    if cur.get("research_development") is not None and cur.get("rnd_ratio") is not None and len(valid) > 1:
        keys = [
            "revenue",
            "gross_profit",
            "research_development",
            "rnd_ratio",
            "operating_income",
            "operating_margin",
        ]
        if last.get("rnd_ratio") is not None:
            t = "研发费用率同比变动 " + diff("rnd_ratio")
            note = f"本季研发费用占营收的 {val('rnd_ratio')}，上年同期为 {val('rnd_ratio', last)}。费用率降低可能来自营收扩大，需同时观察研发费用金额。"
        else:
            t = "研发费用占营收的 " + val("rnd_ratio")
            note = "研发费用为当期计入损益的金额。资本化研发投入与外部收购产生的无形资产通常另行核算。"
        insert_at = next((i for i, p in enumerate(pages) if p["chapter"] == "现金转化"), len(pages) - 2)
        if len(pages) < 17 and len(table(keys)) >= 4:
            pages.insert(
                insert_at, dict(kind="table", chapter="研发投入", title=t, subtitle=note, rows=table(keys))
            )
    methods.append(
        ("可比性", "仅比较同币种、对应期间的数据。基期非正或当期亏损时，不计算常规增速。空缺值不按零处理。")
    )
    if bank:
        methods.append(
            ("银行口径", "银行存款和贷款变动计入经营现金流。本报告不据此计算现金转化率或自由现金流。")
        )
    if cur.get("notes"):
        methods.append(("科目说明", " ".join(cur["notes"][:2])))
    # A historical quarter may draw on many later comparative disclosures.
    # Balance pages so the last one is not left with a single citation.
    links = _links(series, cur, history)
    source_pages = max(1, (len(links) + 7) // 8)
    for i in range(source_pages):
        start = i * len(links) // source_pages
        end = (i + 1) * len(links) // source_pages
        suffix = f"  ·  {i + 1} / {source_pages}" if source_pages > 1 else ""
        add(
            "sources",
            "来源与方法",
            "数据来源与计算口径" + suffix,
            "点击来源名称可查看对应材料。" if series["url"] else "仅使用本次导入的数据，未访问外部财务数据源。",
            links=links[start:end],
            offset=start,
            methods=methods,
        )
    if series["source"] == "东方财富":
        for slide in pages:
            if slide["chapter"] == "财务摘要":
                slide["subtitle"] = (
                    f"金额单位为{unit}。本报告的营收采用营业总收入，利润采用归母净利润，归母净利率按两者之比计算。"
                )
    return dict(
        pages=pages,
        brand=brand,
        colors=tokens(brand),
        company=company,
        cur=cur,
        unit=unit,
        fiscal=fiscal,
        period=period,
        count=len(valid),
        source=series["source"],
        state=series["state"],
        date=date.today().isoformat(),
    )


def render(model, preview_id=""):
    return ENV.get_template("deck.html").render(
        **model, preview_id=preview_id, css=(STATIC_DIR / "deck.css").read_text(encoding="utf-8")
    )
