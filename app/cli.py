"""Generate exactly the same artifacts as the web UI, without starting a server."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from .services import deck_jobs
from .services.deck_data import MAX_UPLOAD, quarter
from .services.deck_theme import validate_color


def run(company, period, history_window=12, refresh=False, csv_path=None, brand_color=""):
    if not 8 <= history_window <= 16:
        raise ValueError("历史窗口应为 8 至 16 个季度。")
    company = company.strip()
    if not company or len(company) > 160 or not company.isprintable():
        raise ValueError("请输入 1 至 160 个字符的公司名或代码。")
    content = None
    if csv_path:
        with Path(csv_path).expanduser().open("rb") as f:
            content = f.read(MAX_UPLOAD + 1)
    if brand_color:
        brand_color = validate_color(brand_color)
    job = deck_jobs.submit(company, quarter(period), history_window, refresh, content, brand_color)
    while job["status"] in ("queued", "running"):
        time.sleep(0.15)
        job = deck_jobs.get(job["id"])
    if job["status"] != "completed":
        raise ValueError(job.get("error") or job["message"])
    for kind in ("html", "pdf"):
        job[kind + "_path"] = str(deck_jobs.artifact(job["id"], kind)[1])
    job.update(
        report_id=job["id"],
        company_name=job["company"],
        calendar_quarter=job["quarter"],
        diagnostics=[],
        pdf_error=None,
    )
    return job


def main():
    parser = argparse.ArgumentParser(description="生成中文财报 PDF 与独立 HTML")
    parser.add_argument("company")
    parser.add_argument("quarter")
    parser.add_argument("--history-window", type=int, default=12)
    parser.add_argument("--force-refresh", action="store_true")
    parser.add_argument("--csv", type=Path)
    parser.add_argument("--brand-color", default="", help="仅此次报告使用的主色，如 #0052D9")
    args = parser.parse_args()
    try:
        result = run(args.company, args.quarter, args.history_window, args.force_refresh, args.csv, args.brand_color)
    except (ValueError, OSError, deck_jobs.QueueFull) as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
