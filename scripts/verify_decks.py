"""Offline end-to-end test, including real Chromium PDF production."""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

from pypdf import PdfReader


def main():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    with tempfile.TemporaryDirectory(prefix="earnings-smoke-") as root:
        os.environ.update(EARNINGS_DIGEST_DATA_DIR=root, EARNINGS_DIGEST_DISABLE_SOURCE_FETCH="1")
        from app.cli import run
        from app.services.deck_data import TEMPLATE

        sample = Path(root) / "custom.csv"
        sample.write_text(TEMPLATE, encoding="utf-8-sig")
        for company, source in [("英伟达", None), ("AAPL", None), ("测试公司", sample)]:
            result = run(company, "2025Q4", 12, csv_path=source)
            pdf = PdfReader(result["pdf_path"])
            assert len(pdf.pages) == result["page_count"] >= 12
            assert all(len(page.extract_text().strip()) > 20 for page in pdf.pages)
            html = Path(result["html_path"]).read_text(encoding="utf-8")
            assert "Namespace(" not in html and "2025Q4" in html
            if not source:
                assert any(page.get("/Annots") for page in pdf.pages)
            if company == "英伟达":
                assert "681.27" in pdf.pages[0].extract_text()
            print(company, len(pdf.pages), "pages OK")


if __name__ == "__main__":
    main()
