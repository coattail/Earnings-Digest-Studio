"""Render the static report catalog to downloadable 16:9 PDFs offline."""

from __future__ import annotations

import argparse
import json
from io import BytesIO
from pathlib import Path

from playwright.sync_api import BrowserContext, sync_playwright
from pypdf import PdfReader

from app.services.pdf_export import PDF_READY_WAIT_UNTIL, build_pdf_export_html


def render_pdf(context: BrowserContext, source: Path, expected_pages: int) -> None:
    # Keep each report's scripts and print styles isolated, sharing Chromium.
    page = context.new_page()
    try:
        html = build_pdf_export_html(source.read_text(encoding="utf-8"), profile="full")
        page.set_content(html, wait_until=PDF_READY_WAIT_UNTIL)
        page.emulate_media(media="print")
        page.evaluate("document.fonts.ready")
        if expected_pages < 1 or page.locator("body.deck .page").count() != expected_pages:
            raise ValueError(f"{source.name} 的页数与目录不符")
        data = page.pdf(
            tagged=True,
            outline=True,
            print_background=True,
            prefer_css_page_size=True,
            margin={"top": "0", "right": "0", "bottom": "0", "left": "0"},
        )
    finally:
        page.close()

    pages = PdfReader(BytesIO(data)).pages
    if len(pages) != expected_pages or any(
        abs(float(p.mediabox.width) / float(p.mediabox.height) - 16 / 9) > 0.005 for p in pages
    ):
        raise ValueError(f"{source.name} 的 PDF 页数或比例异常")
    source.with_suffix(".pdf").write_bytes(data)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path(__file__).resolve().parents[1] / "dist")
    output = parser.parse_args().output
    catalog = json.loads((output / "manifest.json").read_text(encoding="utf-8"))
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        context = browser.new_context(
            viewport={"width": 1600, "height": 900}, device_scale_factor=2, offline=True
        )
        for company in catalog["companies"]:
            for report in company["reports"]:
                source = (output / report["url"]).resolve()
                if source.parent != (output / "reports").resolve() or source.suffix != ".html":
                    raise ValueError(f"无效的报告路径 {report['url']}")
                render_pdf(context, source, report["pages"])
            print(company["ticker"], len(company["reports"]), "PDFs verified", flush=True)
        context.close()
        browser.close()


if __name__ == "__main__":
    main()
