"""HTTP endpoints for the self-contained quarterly slide decks."""

from __future__ import annotations

import re
from typing import Optional

from fastapi import APIRouter, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import FileResponse, Response
from fastapi.routing import APIRoute

from .services import deck_jobs, deck_theme
from .services.company_search import search_companies
from .services.deck_data import MAX_UPLOAD, TEMPLATE
from .services.deck_data import quarter as normalize_quarter


class _BoundedFormRoute(APIRoute):
    """Bound even chunked multipart bodies before the parser can spool a large upload."""

    async def handle(self, scope, receive, send):
        remaining = MAX_UPLOAD + 16 * 1024  # Multipart framing and input fields.

        async def receive_limited():
            nonlocal remaining
            event = await receive()
            remaining -= len(event.get("body", b""))
            if remaining < 0:
                raise HTTPException(413, "文件过大，CSV 上限为 2 MB。")
            return event

        await super().handle(scope, receive_limited, send)


router = APIRouter(prefix="/api", tags=["季度财报"], route_class=_BoundedFormRoute)


@router.get("/companies")
def search(q: str = Query(default="", max_length=200)) -> dict:
    return {"companies": search_companies(q.strip())}


@router.get("/deck-theme")
def deck_theme_preview(company: str = Query(..., min_length=1, max_length=200)) -> dict:
    return deck_theme.identify(company.strip()).info()


@router.get("/template.csv")
def template() -> Response:
    return Response(
        TEMPLATE.encode("utf-8-sig"),
        media_type="text/csv",
        headers={"Content-Disposition": 'attachment; filename="quarterly-template.csv"'},
    )


@router.post("/decks", status_code=202)
def submit_deck(
    company: str = Form(...),
    quarter: str = Form(...),
    history_window: int = Form(default=12, ge=8, le=16),
    force_refresh: bool = Form(False),
    brand_color: str = Form(""),
    file: Optional[UploadFile] = File(None),
) -> dict:
    company = company.strip()
    if not company or len(company) > 160 or not company.isprintable():
        raise HTTPException(400, "请输入 1 至 160 个字符的公司名称或股票代码。")
    try:
        period = normalize_quarter(quarter)
        if brand_color:
            brand_color = deck_theme.validate_color(brand_color)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    content = None
    if file is not None:
        if not str(file.filename or "").lower().endswith(".csv"):
            raise HTTPException(400, "请上传 CSV 文件。")
        content = file.file.read(MAX_UPLOAD + 1)
        if not content:
            raise HTTPException(400, "CSV 文件不能为空。")
        if len(content) > MAX_UPLOAD:
            raise HTTPException(413, "文件过大，CSV 上限为 2 MB。")
    try:
        return deck_jobs.submit(company, period, history_window, force_refresh, content, brand_color)
    except deck_jobs.QueueFull as exc:
        raise HTTPException(429, "生成队列已满，请稍后再试。", headers={"Retry-After": "5"}) from exc


@router.get("/decks")
def list_decks(limit: int = Query(default=50, ge=1, le=200)) -> dict:
    return {"items": deck_jobs.recent(limit)}


@router.get("/decks/{job_id}")
def deck_state(job_id: str) -> dict:
    try:
        return deck_jobs.get(job_id)
    except KeyError as exc:
        raise HTTPException(404, "未找到该报告任务。") from exc


def _artifact(job_id: str, kind: str) -> FileResponse:
    try:
        job, path = deck_jobs.artifact(job_id, kind)
    except KeyError as exc:
        raise HTTPException(404, "未找到可用的报告文件。") from exc
    headers = {
        "Cache-Control": "private, no-store",
        "X-Content-Type-Options": "nosniff",
        "Referrer-Policy": "no-referrer",
    }
    if kind == "preview":
        return FileResponse(path, headers=headers, media_type="text/html")
    name = re.sub(r"[^\w.-]", "-", job.get("ticker") or job["company"])[:48].strip(".-") or "report"
    return FileResponse(
        path,
        headers=headers,
        filename=f"{name}-{job['quarter']}-{job_id[:8]}.{kind}",
        media_type="application/pdf" if kind == "pdf" else "text/html",
    )


@router.get("/decks/{job_id}/preview")
def preview_deck(job_id: str) -> FileResponse:
    return _artifact(job_id, "preview")


@router.get("/decks/{job_id}/download.pdf")
def download_pdf(job_id: str) -> FileResponse:
    return _artifact(job_id, "pdf")


@router.get("/decks/{job_id}/download.html")
def download_html(job_id: str) -> FileResponse:
    return _artifact(job_id, "html")
