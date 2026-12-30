"""Build the public catalog and search index from bundled files only."""

from __future__ import annotations

import argparse
import gzip
import json
import os
import shutil
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TICKERS = ("NVDA", "AAPL", "GOOGL", "MSFT", "AMZN", "META", "AVGO", "TSLA")
REPORTS_PER_COMPANY = 8
HISTORY = 12


def build_company(ticker: str, output: Path) -> dict:
    from app.services import deck, deck_data
    from app.services.company_search import resolve_company
    from app.services.deck_theme import identify

    company = resolve_company(ticker)
    brand = identify(company)
    snapshot = ROOT / "app/data/quarters" / f"{company['cik']}.json.gz"
    with gzip.open(snapshot) as stream:
        periods = sorted((row["period"] for row in deck_data._usable(json.load(stream))), reverse=True)
    if not periods:
        raise ValueError(f"{ticker} 没有可发布的季度快照")

    reports = []
    for period in periods[:REPORTS_PER_COMPANY]:
        series = deck_data.load_series(ticker, period)
        if series["state"] != "内置快照":
            raise ValueError(f"{ticker} {period} 数据并非来自内置快照")
        model = deck.build_model(series, HISTORY)
        url = f"reports/{ticker}-{period}.html"
        (output / url).write_text(deck.render(model), encoding="utf-8")

        current = model["cur"]
        rows = {row["period"]: row for row in series["rows"]}
        previous = rows.get(deck.shift(period, -4))
        income_yoy = None
        if deck.comparable(current, previous, 4):
            income_yoy = deck.change(current["net_income"], previous["net_income"])
        reports.append(dict(
            period=period, end=current["end"], fiscal=model["fiscal"],
            pages=len(model["pages"]), url=url, currency=current["currency"],
            revenue=current["revenue"], net_income=current["net_income"],
            revenue_yoy=current["revenue_yoy"], net_income_yoy=income_yoy,
            net_margin=current["net_margin"],
            revenue_history=[
                rows.get(deck.shift(period, offset), {}).get("revenue")
                for offset in range(1 - HISTORY, 1)
            ],
        ))
    return dict(
        ticker=ticker, name=company["name"], english_name=company["english_name"],
        primary=brand.primary, secondary=brand.secondary, style=brand.style, reports=reports,
    )


def build_directory(output: Path) -> None:
    # Send the autocomplete box only the public display fields. The reporting
    # engine independently resolves the chosen code against the same files.
    from app.services.company_search import _directory

    directory = _directory()
    aliases = {key: [] for key in directory.records}
    for alias, keys in directory.names.items():
        for key in keys:
            aliases[key].append(alias)
    rows = [
        [r["ticker"], r["name"], r["market"], " ".join(aliases[key])]
        for key, r in directory.records.items()
        if r["market"] in {"SEC", "SHA", "SHE", "BSE", "HKEX"}
    ]
    (output / "companies.json").write_text(
        json.dumps(rows, ensure_ascii=False, separators=(",", ":")), encoding="utf-8"
    )


def build_catalog(output: Path) -> None:
    (output / "reports").mkdir(parents=True, exist_ok=True)
    companies = [build_company(ticker, output) for ticker in TICKERS]
    (output / "manifest.json").write_text(
        json.dumps({"companies": companies}, ensure_ascii=False, allow_nan=False),
        encoding="utf-8",
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "dist")
    output = parser.parse_args().output
    # app.config reads these at import time. Disabling network alone still permits
    # existing caches, so give the renderer an empty data directory as well.
    with tempfile.TemporaryDirectory() as data:
        os.environ.update(EARNINGS_DIGEST_DATA_DIR=data, EARNINGS_DIGEST_DISABLE_SOURCE_FETCH="1")
        shutil.copytree(ROOT / "pages", output, dirs_exist_ok=True, ignore=shutil.ignore_patterns(".*"))
        shutil.copyfile(ROOT / "app/static/mark.svg", output / "mark.svg")
        build_catalog(output)
        build_directory(output)


if __name__ == "__main__":
    main()
