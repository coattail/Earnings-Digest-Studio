"""Inline, text-preserving SVGs in a fixed widescreen coordinate system."""

from __future__ import annotations

from html import escape

# The same CSS properties are used by the inline SVG, legend, browser and PDF.
PALETTE = tuple(f"var(--series-{i})" for i in range(6))
DARK = "var(--ink)"
GREY = "var(--muted)"
POSITIVE = "var(--positive)"
NEGATIVE = "var(--negative)"


def svg(parts, width=730, height=366):
    return (
        f'<svg viewBox="0 0 {width} {height}" xmlns="http://www.w3.org/2000/svg" role="img">'
        + "".join(parts)
        + "</svg>"
    )


def text(x, y, label, color=GREY, size=14, weight=500, anchor="middle"):
    return f'<text x="{x:.2f}" y="{y:.2f}" font-size="{size}" text-anchor="{anchor}" font-weight="{weight}" fill="{color}">{escape(str(label))}</text>'


def line(x1, y1, x2, y2, color="var(--rule)", width=1):
    return f'<line x1="{x1:.2f}" y1="{y1:.2f}" x2="{x2:.2f}" y2="{y2:.2f}" stroke="{color}" stroke-width="{width}"/>'


def rect(x, y, w, h, fill, radius=3):
    return f'<rect x="{x:.2f}" y="{y:.2f}" width="{w:.2f}" height="{h:.2f}" rx="{radius}" fill="{fill}"/>'


def short(n):
    if abs(n) >= 1e5 or 0 < abs(n) < 0.01:
        return f"{n:.1e}"
    if abs(n) < 0.00001:
        return "0"
    return f"{n:.{2 if abs(n) < 10 else 1}f}".rstrip("0").rstrip(".")


def cover_chart(rows, scale):
    values = [r.get("revenue") for r in rows]
    lo, hi = min(0, min(v for v in values if v is not None)), max(0, max(v for v in values if v is not None))
    y = lambda v: 315 - 253 * (v - lo) / ((hi - lo) or 1)
    step = 504 / len(rows)
    w = min(74, step * 0.68)
    parts = [line(8, i, 510, i, "var(--grid)") for i in (62, 125, 188, 251, 315)]
    for i, v in enumerate(values):
        if v is None:
            continue
        x = 8 + (i + 0.5) * step
        fill = "var(--flare)" if i + 1 == len(rows) else "var(--bar-old)" if i < len(rows) - 4 else "var(--bar-recent)"
        parts.append(rect(x - w / 2, min(y(0), y(v)), w, max(0.5, abs(y(v) - y(0))), fill, 2))
    parts.append(text(8, 345, rows[0]["period"], "var(--caption)", 15, anchor="start"))
    if len(rows) > 1:
        parts.append(text(510, 345, rows[-1]["period"], "var(--flare)", 15, 600, "end"))
    parts.append(text(510, max(24, y(values[-1]) - 14), short(values[-1] / scale), "var(--title)", 23, 700, "end"))
    return svg(parts, 520, 360)


def trend(rows, keys, scale=1, mode="bar"):
    series = [[r.get(key) / scale if r.get(key) is not None else None for r in rows] for key in keys]
    values = [v for points in series for v in points if v is not None]
    if not values:
        return ""
    lo, hi = min(values), max(values)
    if mode == "bar" or hi == lo:
        lo, hi = min(0, lo), max(0, hi) or 0
    if mode == "line":
        pad = max(0.5, (hi - lo) * 0.13)
        lo, hi = lo - pad, hi + pad
    if hi == lo:
        hi += 1
    y = lambda v: 312 - 270 * (v - lo) / (hi - lo)
    step = 636 / len(rows)
    parts = []
    for k in range(5):
        v = lo + (hi - lo) * k / 4
        parts += [line(76, y(v), 715, y(v)), text(65, y(v) + 5, short(v), size=13, anchor="end")]
    if hi >= 0 >= lo:
        parts.append(line(76, y(0), 715, y(0), "var(--axis)", 1.3))
    for i, r in enumerate(rows):
        x = 76 + step * (i + 0.5)
        if len(rows) <= 12 or (len(rows) - 1 - i) % 2 == 0:
            parts.append(text(x, 349, r["period"][2:], size=13))
    for j, points in enumerate(series):
        prev = None
        color = PALETTE[j]
        for i, v in enumerate(points):
            if v is None:
                prev = None
                continue
            x = 76 + step * (i + 0.5)
            if mode == "bar":
                bar = min(64, step * 0.69 / len(keys))
                col = (
                    color
                    if len(keys) > 1
                    else (NEGATIVE if v < 0 else color if i == len(rows) - 1 else "var(--history)")
                )
                parts.append(
                    rect(
                        x + (j - len(keys) / 2) * bar + 1,
                        min(y(0), y(v)),
                        bar - 2,
                        max(0.6, abs(y(v) - y(0))),
                        col,
                        2,
                    )
                )
                if len(keys) == 1 and (len(rows) <= 12 or (len(rows) - i - 1) % 2 == 0):
                    label = short(v)
                    if len(label) < 7 or len(rows) <= 8:
                        parts.append(text(x, y(v) + (-10 if v >= 0 else 16), label, DARK, 13, 600))
            else:
                if prev:
                    parts.append(line(*prev, x, y(v), color, 3.4))
                prev = (x, y(v))
                parts.append(
                    f'<circle cx="{x:.2f}" cy="{y(v):.2f}" r="4.8" fill="{color}" stroke="white" stroke-width="1.5"/>'
                )
    return svg(parts)


def waterfall(labels, amounts, scale):
    """Both endpoints are balances, interior values are signed changes."""
    running = 0
    legs = []
    for i, v in enumerate(amounts):
        start = 0 if i in (0, len(amounts) - 1) else running
        running = start + v
        legs.append((start, running))
    values = [v for pair in legs for v in pair]
    lo, hi = min(values), max(values)
    y = lambda v: 298 - 246 * (v - lo) / ((hi - lo) or 1)
    step = 700 / len(legs)
    parts = [line(10, y(0), 720, y(0), "var(--axis)")]
    for i, (a, b) in enumerate(legs):
        x = 15 + (i + 0.5) * step
        final = i == len(legs) - 1
        total = i == 0 or final
        color = DARK if total else NEGATIVE if b < a else POSITIVE
        if not final:
            parts.append(line(x, y(b), x + step, y(b), "var(--axis)", 1.5))
        parts.append(rect(x - 0.33 * step, min(y(a), y(b)), 0.66 * step, max(abs(y(b) - y(a)), 1), color))
        label = ("+" if not total and amounts[i] > 0 else "") + short(amounts[i] / scale)
        parts.append(text(x, min(y(a), y(b)) - 12, label, color, 18, 650))
        parts.append(text(x, 342, labels[i], DARK, 16, 600))
    return svg(parts)
