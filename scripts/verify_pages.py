"""Exercise the deployed browser stack with deterministic, offline statement data."""

from __future__ import annotations

from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import expect, sync_playwright
from pypdf import PdfReader

SITE = Path(__file__).resolve().parents[1] / "dist"


def statement(route):
    # Synthetic earnings statement. A broken endpoint or accidental use of
    # any non-packaged assets must not make a call outside the test process.
    parts = urlsplit(route.request.url)
    if parts.hostname == "127.0.0.1":
        route.continue_()
        return
    if parts.hostname != "datacenter-web.eastmoney.com":
        route.abort()
        return
    query = parse_qs(parts.query)
    assert query["filter"] == ['(SECURITY_CODE="600519")']
    rows = []
    if query["reportName"] == ["RPT_DMSK_FN_INCOME"]:
        rows = [
            dict(SECUCODE="600519.SH", SECURITY_CODE="600519", ORG_CODE="test",
                 REPORT_DATE=f"{year}-03-31", TOTAL_OPERATE_INCOME=amount, PARENT_NETPROFIT=amount / 5)
            for year, amount in ((2024, 1000000000), (2025, 1234000000))
        ]
    route.fulfill(json={"success": True, "result": {"data": rows}},
                  headers={"Access-Control-Allow-Origin": "*"})


def main():
    handler = partial(SimpleHTTPRequestHandler, directory=str(SITE))
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server, sync_playwright() as pw:
        Thread(target=server.serve_forever, daemon=True).start()
        browser = pw.chromium.launch(headless=True)
        try:
            page = browser.new_page()
            page.route("**/*", statement)
            page.goto(f"http://127.0.0.1:{server.server_port}/")
            expect(page.locator("#loading")).to_be_hidden()
            page.fill("#company", "600519")
            page.select_option("#year", "2025")
            page.check('[name=quarter][value=Q1]')
            page.click("#generate")
            expect(page.locator("#feedback")).to_contain_text("已生成", timeout=60000)
            expect(page.locator("#loading")).to_be_hidden()
            cover = page.frame_locator("#frame").locator(".cover")
            expect(cover).to_contain_text("贵州茅台")
            expect(cover).to_contain_text("12.34")
            with page.expect_download() as html:
                page.click("#html")
            source = html.value.path().read_text(encoding="utf-8")
            assert "2025Q1" in source and "东方财富" in source
            with page.expect_download(timeout=60000) as pdf:
                page.click("#pdf")
            pages = PdfReader(pdf.value.path()).pages
            assert len(pages) == source.count('<section class="page ') > 1
            assert pages[-1].get("/Annots")
            assert all(p.mediabox.width * 9 == p.mediabox.height * 16 for p in pages)
            page.check('[name=quarter][value=Q2]')
            page.click("#generate")
            expect(page.locator("#feedback")).to_contain_text("未取得 2025Q2")
            print("Browser report, PDF, offline HTML and missing quarter verified.")
        finally:
            browser.close()
            server.shutdown()


if __name__ == "__main__":
    main()
