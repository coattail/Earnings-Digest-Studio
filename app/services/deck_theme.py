"""Offline, issuer-specific presentation design. No user-supplied CSS or remote assets."""

from __future__ import annotations

import csv
import re
import unicodedata
from dataclasses import dataclass
from functools import lru_cache
from hashlib import sha256
from pathlib import Path

from .company_search import CompanySearchError, resolve_company

_DATA = Path(__file__).resolve().parents[1] / "data"
STYLES = {"circuit", "wave", "heritage", "minimal", "kinetic", "editorial", "mosaic", "retail", "cinema"}


@dataclass(frozen=True)
class Brand:
    primary: str
    secondary: str
    style: str
    matched: bool = True
    custom: bool = False

    def info(self):
        return dict(vars(self))


def validate_color(color: str) -> str:
    if not re.fullmatch(r"#[0-9a-fA-F]{6}", color):
        raise ValueError("请选择六位十六进制主色，例如 #0052D9。")
    return color.upper()


def _key(ticker):
    return "BRK.B" if ticker.upper() == "BRK-B" else ticker.upper()


@lru_cache(maxsize=1)
def brand_directory() -> dict[str, Brand]:
    result = {}
    for region in ("us", "asia"):
        with (_DATA / f"brands_{region}.csv").open(encoding="utf-8-sig", newline="") as stream:
            for row in csv.DictReader(stream):
                key = _key(row["ticker"])
                if not key or key in result or row["style"] not in STYLES:
                    raise ValueError(f"请检查公司配色记录 {key}")
                result[key] = Brand(
                    validate_color(row["primary"]), validate_color(row["secondary"]), row["style"]
                )
    return result


# These are sector-inspired designs, not representations of an issuer's official colors.
_SECTORS = (
    (
        r"银行|证券|保险|信托|基金|bank|banc|credit|financial|insurance|capital|realty|real estate",
        "editorial",
        ("184476", "32495C", "17575C", "753746"),
        "BC954C",
    ),
    (
        r"白酒|酿酒|酒业|酒厂|酒坊|中药|茶业|老窖|distiller|winery",
        "heritage",
        ("972A32", "9B3020", "7F2638", "7C3033"),
        "CDA34E",
    ),
    (
        r"电子|半导体|芯片|集成电路|晶圆|微电|精密|机器人|semiconductor|microchip|silicon|robotic",
        "circuit",
        ("0087A1", "3879DB", "6F9D00", "5967CB"),
        "42BBD0",
    ),
    (
        r"汽车|航空|物流|重工|机械|航运|动力|auto|motors|airlines|aero|transport|machinery",
        "kinetic",
        ("C12F31", "025BAD", "205D78", "DE602C"),
        "354158",
    ),
    (
        r"医|制药|生物|健康|药业|medical|health|biotech|pharma|therapeutics|diagnostic",
        "minimal",
        ("007C84", "2866AF", "196B9C", "7447A4"),
        "41BDB0",
    ),
    (
        r"新能源|电力|能源|环保|环境|电气|energy|renewable|solar|power|environment",
        "wave",
        ("087F67", "018A98", "225C8A", "429145"),
        "7EC55A",
    ),
    (
        r"网络|通信|电信|信息|互联|数据|智能|云计算|软件|software|network|digital|telecom|internet|technolog",
        "wave",
        ("005BBC", "444ABB", "106AA3", "1C469C"),
        "31C7FB",
    ),
    (
        r"食品|商贸|百货|超市|餐饮|零售|家居|乳业|服饰|饮料|foods|retail|brands|restaurants|apparel",
        "retail",
        ("E25824", "AE2555", "D69B16", "118264"),
        "103753",
    ),
)
_DEFAULTS = (
    ("1B5173", "1793A1", "editorial"),
    ("246C65", "C79945", "minimal"),
    ("35549A", "80CDDD", "wave"),
    ("525098", "D47945", "mosaic"),
    ("8F3B51", "BA9560", "editorial"),
    ("136987", "D99426", "minimal"),
)


def _derived(company: dict) -> Brand:
    name = unicodedata.normalize("NFKC", company["name"]).casefold().strip()
    identity = company.get("cik") or company.get("ticker") or name
    index = int.from_bytes(sha256(identity.encode()).digest()[:4], "big")
    text = name + " " + company.get("english_name", "").casefold()
    for pattern, style, colors, secondary in _SECTORS:
        if re.search(pattern, text):
            return Brand("#" + colors[index % len(colors)], "#" + secondary, style, matched=False)
    primary, secondary, style = _DEFAULTS[index % len(_DEFAULTS)]
    return Brand("#" + primary, "#" + secondary, style, matched=False)


def identify(company: dict | str, brand_color: str = "") -> Brand:
    """CSV imports only borrow a visual identity. They retain their own data and title."""
    if isinstance(company, str) or not company.get("ticker"):
        name = company if isinstance(company, str) else company["name"]
        try:
            company = resolve_company(name)
        except CompanySearchError:
            company = {"name": name}
    found = brand_directory().get(_key(company.get("ticker", ""))) or _derived(company)
    if not brand_color:
        return found
    return Brand(validate_color(brand_color), found.secondary, found.style, found.matched, True)


def _rgb(color):
    return tuple(int(color[i : i + 2], 16) for i in (1, 3, 5))


def mix(a, b, fraction):
    return "#" + "".join(f"{round(x + (y - x) * fraction):02X}" for x, y in zip(_rgb(a), _rgb(b)))


def _lum(color):
    def linear(v):
        v /= 255
        return v / 12.92 if v <= 0.04045 else ((v + 0.055) / 1.055) ** 2.4

    r, g, b = map(linear, _rgb(color))
    return 0.2126 * r + 0.7152 * g + 0.0722 * b


def contrast(a, b):
    x, y = sorted((_lum(a), _lum(b)))
    return (y + 0.05) / (x + 0.05)


def _legible(color, background, limit=4.5):
    """Preserve the original hue where possible, including on light yellow brands."""
    if contrast(color, background) >= limit:
        return color
    target = "#000000" if _lum(background) > 0.179 else "#FFFFFF"
    for n in range(1, 21):
        candidate = mix(color, target, n / 20)
        if contrast(candidate, background) >= limit:
            return candidate
    return target


def _distance(a, b):
    return sum((x - y) ** 2 for x, y in zip(_rgb(a), _rgb(b)))


def _series(primary, secondary):
    # Make closely related corporate colors distinguishable on a white plotting field.
    result = [_legible(primary, "#FFFFFF", 3)]
    for candidate in (secondary, "#233E5A", "#CB7723", "#008A85", "#7553A6", "#C43A63", "#5687B4", "#679130"):
        candidate = _legible(candidate, "#FFFFFF", 3)
        if all(_distance(candidate, c) >= 72**2 for c in result):
            result.append(candidate)
            if len(result) == 6:
                break
    # Choose the most separated remaining swatch when both brand colors
    # already lie close to several of the standard data colors.
    reserve = ("#542751", "#995B16", "#317790", "#A7252C", "#07674F", "#2635A7", "#7F819B", "#728832")
    while len(result) < 6:
        result.append(max(reserve, key=lambda c: min(_distance(c, r) for r in result)))
    return result


def tokens(brand: Brand) -> dict[str, str]:
    """Build a new, validated set of CSS tokens for each job, never shared mutable state."""
    p, s, style = brand.primary, brand.secondary, brand.style
    white = "#FFFFFF"
    light = style in ("minimal", "mosaic", "kinetic")
    ink = mix("#101521", p, 0.085 if style in ("circuit", "kinetic", "retail", "cinema") else 0.22)
    if style == "retail" and _lum(s) < 0.10:
        ink = mix(s, "#101521", 0.21)
    cover = {
        "circuit": mix("#07090C", p, 0.025),
        "cinema": "#111114",
        "wave": _legible(mix(p, "#071334", 0.48), white, 8),
        "heritage": mix(p, "#300811", 0.42),
        "minimal": "#F5F5F7",
        "kinetic": "#FAFAFA",
        "editorial": mix(ink, p, 0.08),
        "mosaic": mix(white, p, 0.035),
        "retail": mix(ink, s, 0.22),
    }[style]
    if not light:
        cover = _legible(cover, white, 7)
    glow = cover
    if style in ("wave", "heritage", "cinema", "circuit", "retail"):
        strength = {"wave": 0.75, "heritage": 0.42, "cinema": 0.22, "circuit": 0.055, "retail": 0.045}
        glow = _legible(mix(cover, p, strength[style]), white, 6)
    title = ink if light else white
    signal = s if style in ("wave", "heritage") and not brand.custom else p
    if style == "editorial" and _lum(p) < 0.12 and not brand.custom:
        signal = s
    limiting_bg = max((cover, glow), key=_lum) if not light else cover
    flare = _legible(signal, limiting_bg, 4.7)
    panel = mix(white, p, 0.064)
    focus = mix(white, p, 0.116)
    accent = _legible(p, focus, 4.6)
    palette = _series(p, s)
    ribbon = (p, s, palette[2], palette[3])
    if style == "mosaic":
        if (p, s) == ("#4285F4", "#EA4335"):
            ribbon = (p, s, "#FBBC05", "#34A853")
        elif (p, s) == ("#0078D4", "#7FBA00"):
            ribbon = ("#F25022", s, "#00A4EF", "#FFB900")
    result = {
        "primary": p,
        "secondary": s,
        "ink": ink,
        "accent": accent,
        "second-ink": _legible(s, panel),
        "series-ink": _legible(palette[2], panel),
        "head": ink if style in ("minimal", "circuit", "kinetic", "retail") else _legible(p, white, 6.0),
        "glow": glow,
        "paper": white,
        "panel": panel,
        "zebra": mix(white, p, 0.035),
        "focus": focus,
        "muted": mix("#47515E", ink, 0.16),
        "rule": mix(white, ink, 0.16),
        "divider": mix(white, ink, 0.26),
        "mint": _legible(signal, ink, 5.3),
        "on-ink": mix(white, ink, 0.20),
        "ink-rule": mix(ink, white, 0.29),
        "cover": cover,
        "title": title,
        "flare": flare,
        "caption": _legible(mix(cover, title, 0.77), limiting_bg, 4.7),
        "grid": mix(cover, title, 0.19),
        "line": mix(cover, title, 0.29),
        "bar-old": mix(cover, flare, 0.48),
        "bar-recent": mix(cover, flare, 0.76),
        "history": mix(palette[0], white, 0.46),
        "axis": mix(white, ink, 0.44),
        "positive": "#076B4E",
        "negative": "#A5362E",
    }
    result.update({f"ribbon-{i}": value for i, value in enumerate(ribbon)})
    result.update({f"series-{i}": value for i, value in enumerate(palette)})
    return result
