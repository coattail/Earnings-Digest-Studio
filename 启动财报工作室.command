#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
if [ ! -x .venv/bin/python ]; then
    python3 -m venv .venv
fi
if ! .venv/bin/python -c 'from app.main import app' >/dev/null 2>&1; then
    .venv/bin/python -m pip install -e .
fi
if ! .venv/bin/python -c 'from playwright.sync_api import sync_playwright; p=sync_playwright().start(); p.chromium.launch(headless=True).close(); p.stop()' >/dev/null 2>&1; then
    .venv/bin/python -m playwright install chromium
fi
port="${PORT:-8765}"
echo "在浏览器访问 http://127.0.0.1:${port} ，按 Control+C 停止服务。"
exec .venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port "$port"
