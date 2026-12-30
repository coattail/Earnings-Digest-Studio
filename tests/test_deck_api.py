"""Exercise real lookup, analysis and HTML rendering offline. Stub only Chromium."""

from __future__ import annotations

import os
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
from threading import BoundedSemaphore, Event
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.deck_api import router
from app.services import deck_data, deck_jobs

FORM = {"company": "英伟达", "quarter": "2025 年第四季度"}
DECKS = "/api/decks"


class DeckApiTest(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.enter_context(patch.dict(os.environ, EARNINGS_DIGEST_DISABLE_SOURCE_FETCH="1"))
        stack.enter_context(patch.object(deck_data, "CACHE_DIR", self.root / "cache"))
        stack.enter_context(patch.object(deck_jobs, "EXPORT_DIR", self.root / "exports"))
        stack.enter_context(patch.object(deck_jobs, "DB_PATH", self.root / "jobs.sqlite3"))
        self.export = stack.enter_context(
            patch.object(deck_jobs, "export_html_to_pdf", side_effect=self.fake_pdf)
        )
        pool = ThreadPoolExecutor(max_workers=2)
        stack.enter_context(patch.object(deck_jobs, "_POOL", pool))
        stack.enter_context(pool)
        self.client = stack.enter_context(self.new_client())

    @staticmethod
    def new_client():
        app = FastAPI()
        app.include_router(router)
        return TestClient(app)

    @staticmethod
    def fake_pdf(stem, html):
        path = deck_jobs.EXPORT_DIR / (stem + ".pdf")
        path.write_bytes(b"%PDF-1.7\n" + stem.encode() + b"\n%%EOF")
        return str(path)

    def submit(self, data=None, files=None):
        response = self.client.post(DECKS, data=data or FORM, files=files)
        self.assertEqual(response.status_code, 202, response.text)
        job = response.json()
        self.assertEqual(job["status"], "queued")
        self.assertIsNotNone(datetime.fromisoformat(job["created_at"]).tzinfo)
        self.assertNotIn("_pid", job)
        return job["id"]

    def wait_for(self, job_id, expected="completed"):
        deadline = time.monotonic() + 8
        last = -1
        while time.monotonic() < deadline:
            response = self.client.get(f"{DECKS}/{job_id}")
            self.assertEqual(response.status_code, 200)
            job = response.json()
            self.assertGreaterEqual(job["progress"], last)
            last = job["progress"]
            if job["status"] in ("completed", "failed"):
                self.assertEqual(job["status"], expected, job)
                return job
            time.sleep(0.02)
        self.fail("Deck job did not reach a terminal state")

    def test_lookup_and_bundled_quarter(self):
        result = self.client.get("/api/companies", params={"q": "英伟达"}).json()
        self.assertEqual(result["companies"][0]["ticker"], "NVDA")
        job = self.wait_for(self.submit())
        self.assertEqual(job["quarter"], "2025Q4")
        self.assertEqual(job["progress"], 100)
        self.assertEqual(job["ticker"], "NVDA")
        self.assertGreater(job["page_count"], 5)
        preview = self.client.get(job["preview_url"])
        self.assertIn(job["pdf_download_url"], preview.text)
        html = self.client.get(job["html_download_url"])
        self.assertNotIn(job["pdf_download_url"], html.text)
        self.assertIn("681.27", html.text)
        self.assertEqual(self.export.call_args.args[1], html.text)
        pdf = self.client.get(job["pdf_download_url"])
        self.assertEqual(pdf.headers["content-type"], "application/pdf")
        self.assertIn("NVDA-2025Q4-", pdf.headers["content-disposition"])
        self.assertIn(job["id"].encode(), pdf.content)
        with self.new_client() as reopened:
            self.assertEqual(reopened.get(DECKS).json()["items"], [job])

    def test_separate_submissions_never_overwrite_each_other(self):
        body = self.client.get("/api/template.csv").content
        data = dict(FORM, company="图表 <公司> & Co.", history_window=8)
        first = self.submit(data, files={"file": ("quarter.csv", body)})
        second = self.submit(data, files={"file": ("quarter.csv", body)})
        a, b = self.wait_for(first), self.wait_for(second)
        self.assertNotEqual(a["id"], b["id"])
        self.assertEqual(a["source"], "用户导入")
        self.assertEqual(a["history_window"], 8)
        self.assertIn("图表 &lt;公司&gt; &amp; Co.", self.client.get(a["preview_url"]).text)
        self.assertNotEqual(
            self.client.get(a["pdf_download_url"]).content, self.client.get(b["pdf_download_url"]).content
        )
        self.assertEqual(self.client.get(DECKS + "?limit=1").json()["items"], [b])

    def test_request_validation_and_upload_limits(self):
        for params, status in [
            ({"data": dict(FORM, company="  ")}, 400),
            ({"data": dict(FORM, quarter="2025Q5")}, 400),
            ({"data": dict(FORM, history_window="0")}, 422),
            ({"data": FORM, "files": {"file": ("test.txt", b"raw")}}, 400),
            ({"data": FORM, "files": {"file": ("test.csv", b"")}}, 400),
            ({"data": FORM, "files": {"file": ("test.csv", b"x" * (deck_data.MAX_UPLOAD + 1))}}, 413),
            ({"data": FORM, "files": {"file": ("test.csv", b"x" * (deck_data.MAX_UPLOAD + 65536))}}, 413),
        ]:
            self.assertEqual(self.client.post(DECKS, **params).status_code, status)
        self.assertEqual(self.client.get(DECKS).json()["items"], [])

    def test_invalid_data_is_not_replaced_by_an_older_report(self):
        previous = self.wait_for(self.submit())
        failed = self.wait_for(self.submit(files={"file": ("invalid.csv", b"missing\n123")}), "failed")
        self.assertIn("CSV", failed["error"])
        self.assertNotIn("preview_url", failed)
        self.assertNotIn("pdf_download_url", failed)
        self.assertEqual(self.client.get(previous["pdf_download_url"]).status_code, 200)
        self.assertEqual(self.client.get(f"{DECKS}/{failed['id']}/preview").status_code, 404)

    def test_color_preview_and_export_agree(self):
        info = self.client.get("/api/deck-theme", params={"company": "英伟达"}).json()
        self.assertEqual(info["primary"], "#76B900")
        self.assertTrue(info["matched"])
        self.assertFalse(self.client.get("/api/deck-theme", params={"company": "样本企业甲"}).json()["matched"])
        rejected = self.client.post(DECKS, data=dict(FORM, brand_color="#123456;}"))
        self.assertEqual(rejected.status_code, 400)
        self.assertFalse(self.client.get(DECKS).json()["items"])
        custom = self.wait_for(self.submit(dict(FORM, brand_color="#123abc")))
        self.assertTrue(custom["theme"]["custom"])
        for key in ("preview_url", "html_download_url"):
            self.assertIn("--primary:#123ABC;", self.client.get(custom[key]).text)
        self.assertIn("--primary:#123ABC;", self.export.call_args.args[1])
        self.assertEqual(self.wait_for(self.submit())["theme"], info)

    def test_capacity_and_incomplete_files(self):
        entered, release = Event(), Event()

        def blocked(stem, html):
            entered.set()
            if not release.wait(5):
                raise RuntimeError("test timed out")
            return self.fake_pdf(stem, html)

        self.export.side_effect = blocked
        with patch.object(deck_jobs, "_CAPACITY", BoundedSemaphore(1)):
            try:
                job_id = self.submit()
                self.assertTrue(entered.wait(5))
                self.assertEqual(self.client.post(DECKS, data=FORM).status_code, 429)
                self.assertEqual(self.client.get(f"{DECKS}/{job_id}/download.html").status_code, 404)
            finally:
                release.set()
            job = self.wait_for(job_id)
        path = deck_jobs.EXPORT_DIR / f"deck-{job_id}.pdf"
        path.unlink()
        self.assertEqual(self.client.get(job["pdf_download_url"]).status_code, 404)
        path.symlink_to(deck_jobs.DB_PATH)
        self.assertEqual(self.client.get(job["pdf_download_url"]).status_code, 404)
        self.assertEqual(self.client.get(f"{DECKS}/{job_id}").json()["status"], "failed")

    def test_export_failure_cannot_expose_arbitrary_paths(self):
        self.export.side_effect = lambda stem, html: str(deck_jobs.DB_PATH)
        with self.assertLogs(deck_jobs.__name__, level="ERROR"):
            job = self.wait_for(self.submit(), "failed")
        self.assertIn("PDF", job["error"])
        self.assertNotIn(str(self.root), job["error"])
        for key in (job["id"], "bad-id", "f" * 32):
            for suffix in ("preview", "download.pdf", "download.html"):
                self.assertEqual(self.client.get(f"{DECKS}/{key}/{suffix}").status_code, 404)

    def test_interrupted_job_does_not_remain_queued_forever(self):
        with (
            patch.object(deck_jobs._POOL, "submit"),
            patch.object(deck_jobs, "_CAPACITY", BoundedSemaphore(1)),
        ):
            job_id = self.submit()
        with deck_jobs._db() as db:
            db.execute(
                "UPDATE decks SET state=replace(state, ?, ?) WHERE id=?",
                (
                    self.client.get(f"{DECKS}/{job_id}").json()["updated_at"],
                    "2001-01-01T00:00:00+00:00",
                    job_id,
                ),
            )
        with self.new_client() as reopened:
            status = reopened.get(f"{DECKS}/{job_id}").json()
            self.assertEqual(status["status"], "failed")
            self.assertIn("中断", status["error"])
            self.assertNotIn("preview_url", status)
