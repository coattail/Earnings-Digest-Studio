"""Local asynchronous PDF jobs. Each submission owns an immutable set of files."""

from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import BoundedSemaphore

from ..config import DATA_DIR, EXPORT_DIR
from .deck import build_model, render
from .deck_data import load_series
from .pdf_export import export_html_to_pdf

logger = logging.getLogger(__name__)
DB_PATH = DATA_DIR / "decks.sqlite3"
# Bound both active Chromium instances and in-memory CSVs waiting for a worker.
_POOL = ThreadPoolExecutor(max_workers=2, thread_name_prefix="deck")
_CAPACITY = BoundedSemaphore(8)
_TYPES = {"preview": "preview.html", "html": "html", "pdf": "pdf"}


class QueueFull(Exception):
    pass


def _db():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(DB_PATH, timeout=10, isolation_level=None)
    connection.execute("CREATE TABLE IF NOT EXISTS decks (id TEXT PRIMARY KEY, state TEXT NOT NULL)")
    return closing(connection)


def _save(job: dict) -> None:
    job["updated_at"] = datetime.now(timezone.utc).isoformat()
    with _db() as db:
        db.execute(
            "INSERT INTO decks VALUES (?, ?) ON CONFLICT(id) DO UPDATE SET state=excluded.state",
            (job["id"], json.dumps(job, ensure_ascii=False)),
        )


def _paths(job_id: str) -> dict[str, Path]:
    if not re.fullmatch(r"[0-9a-f]{32}", job_id):
        raise KeyError(job_id)
    return {key: EXPORT_DIR / f"deck-{job_id}.{extension}" for key, extension in _TYPES.items()}


def _interrupted(job: dict, pid: int) -> bool:
    # No raw upload is persisted, so a terminated worker cannot replay a job.
    if datetime.now(timezone.utc) - datetime.fromisoformat(job["updated_at"]) > timedelta(minutes=30):
        return True
    if os.name == "posix" and pid > 0 and pid != os.getpid():
        try:
            os.kill(pid, 0)  # Process existence check, sends no signal.
        except ProcessLookupError:
            return True
        except PermissionError:
            pass
    return False


def _public(job: dict) -> dict:
    job = job.copy()
    pid = job.pop("_pid")
    if job["status"] in {"queued", "running"} and _interrupted(job, pid):
        message = "生成任务已中断，请重新提交。"
        job.update(status="failed", error=message, message=message)
    elif job["status"] == "completed":
        job_id = job["id"]
        if not all(path.is_file() and not path.is_symlink() for path in _paths(job_id).values()):
            message = "报告文件不完整，请重新生成。"
            job.update(status="failed", error=message, message=message)
        else:
            root = "/api/decks/" + job_id
            job.update(
                preview_url=root + "/preview",
                pdf_download_url=root + "/download.pdf",
                html_download_url=root + "/download.html",
            )
    return job


def get(job_id: str) -> dict:
    _paths(job_id)
    with _db() as db:
        row = db.execute("SELECT state FROM decks WHERE id=?", (job_id,)).fetchone()
    if not row:
        raise KeyError(job_id)
    return _public(json.loads(row[0]))


def recent(limit: int = 50) -> list[dict]:
    with _db() as db:
        rows = db.execute("SELECT state FROM decks ORDER BY rowid DESC LIMIT ?", (limit,)).fetchall()
    return [_public(json.loads(row[0])) for row in rows]


def artifact(job_id: str, kind: str) -> tuple[dict, Path]:
    job = get(job_id)
    if job["status"] != "completed":
        raise KeyError(job_id)
    return job, _paths(job_id)[kind]


def _run(job: dict, refresh: bool, content: bytes | None) -> None:
    def update(progress, message, status="running", **values):
        job.update(status=status, progress=progress, message=message, **values)
        _save(job)

    job_id = job["id"]
    paths = _paths(job_id)
    try:
        update(10, "正在校验 CSV 数据…" if content is not None else "正在核对公司与财报期间…")
        try:
            data = load_series(job["company"], job["quarter"], refresh, content)
        except ValueError as exc:
            message = str(exc)
            if getattr(exc, "suggestions", None):
                message += " 可选代码包括 " + "、".join(exc.suggestions[:5]) + "。"
            update(10, message, "failed", error=message)
            return
        company = data["company"]
        update(
            45,
            "正在计算单季指标与历史变化…",
            company=company["name"],
            ticker=company["ticker"],
            source=data["source"],
            source_state=data["state"],
        )
        model = build_model(data, job["history_window"], job["brand_color"])
        update(65, "正在排版报告与图表…", page_count=len(model["pages"]), theme=model["brand"].info())
        html = render(model)
        preview = render(model, preview_id=job_id)
        EXPORT_DIR.mkdir(parents=True, exist_ok=True)
        if any(path.exists() or path.is_symlink() for path in paths.values()):
            raise FileExistsError("Unexpected existing output")
        update(82, "正在导出 PDF…")
        pdf = Path(export_html_to_pdf("deck-" + job_id, html))
        if pdf != paths["pdf"] or pdf.is_symlink() or not pdf.is_file():
            raise OSError("Missing PDF")
        with pdf.open("rb") as stream:
            if stream.read(5) != b"%PDF-":
                raise ValueError("Invalid PDF")
        # Until the final DB commit all download endpoints reject this ID.
        for key, content_html in (("html", html), ("preview", preview)):
            with paths[key].open("x", encoding="utf-8") as file:
                file.write(content_html)
        update(100, "报告已生成。", "completed")
    except Exception as exc:
        logger.exception("Deck generation failed for %s", job_id)
        message = (
            "PDF 导出失败，请确认 Chromium 已安装，稍后重试。"
            if job["progress"] >= 82
            else "生成报告失败，请检查数据后重试。"
        )
        if isinstance(exc, ValueError) and str(exc).startswith(
            ("报告内容超出页面边界", "PDF 页数或比例异常")
        ):
            message = str(exc) + " 请尝试缩短历史窗口。"
        update(job["progress"], message, "failed", error=message)
    finally:
        _CAPACITY.release()


def submit(
    company: str, period: str, window: int, refresh: bool, content: bytes | None, brand_color: str = ""
) -> dict:
    if not _CAPACITY.acquire(blocking=False):
        raise QueueFull
    job = dict(
        id=uuid.uuid4().hex,
        status="queued",
        message="已加入生成队列。",
        progress=0,
        company=company,
        brand_color=brand_color,
        quarter=period,
        history_window=window,
        _pid=os.getpid(),
        created_at=datetime.now(timezone.utc).isoformat(),
    )
    try:
        _save(job)
        try:
            _POOL.submit(_run, job.copy(), refresh, content)
        except RuntimeError as exc:
            job.update(status="failed", error="任务未启动，请重新提交。", message="任务未启动，请重新提交。")
            _save(job)
            raise QueueFull from exc
    except Exception:
        _CAPACITY.release()
        raise
    return _public(job)
