"""Package a self-hosted WebAssembly report renderer for the Pages site."""

from __future__ import annotations

import hashlib
import json
import shutil
import tarfile
import time
import zipfile
from pathlib import Path
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / "build/browser"
SITE = ROOT / "dist"
PYODIDE = "0.28.3"
PDF_LIB = "1.17.1"
# The npm release includes a lockfile with a SHA-256 for every Pyodide wheel.
PYODIDE_SHA = "bc3accb122c2c5d840b26ce56b100a21ab94aea4fe387a5b5c072ec6a88b7a62"
PDF_LIB_SHA = "a7cc1eaf12e41e612a7be581162a63b18118aefc01e90f6a1f35347b1f324a1c"


def download(url: str, expected: str) -> Path:
    path = CACHE / url.rsplit("/", 1)[1]
    if path.is_file() and hashlib.sha256(path.read_bytes()).hexdigest() == expected:
        return path
    for attempt in range(3):
        try:
            with urlopen(url, timeout=60) as response:
                content = response.read()
            break
        except OSError:
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)
    if hashlib.sha256(content).hexdigest() != expected:
        raise ValueError(f"Unexpected SHA-256 for {url}")
    path.write_bytes(content)
    return path


def package_runtime(runtime: Path) -> None:
    CACHE.mkdir(parents=True, exist_ok=True)
    runtime.mkdir(parents=True, exist_ok=True)
    core = download(f"https://registry.npmjs.org/pyodide/-/pyodide-{PYODIDE}.tgz", PYODIDE_SHA)
    with tarfile.open(core) as package:
        for name in ("pyodide.js", "pyodide.asm.js", "pyodide.asm.wasm", "python_stdlib.zip", "pyodide-lock.json"):
            (runtime / name).write_bytes(package.extractfile("package/" + name).read())

    lock = json.loads((runtime / "pyodide-lock.json").read_text(encoding="utf-8"))
    for name in ("jinja2", "markupsafe"):
        wheel = lock["packages"][name]
        url = f"https://cdn.jsdelivr.net/pyodide/v{PYODIDE}/full/{wheel['file_name']}"
        shutil.copyfile(download(url, wheel["sha256"]), runtime / wheel["file_name"])

    pdf = download(f"https://registry.npmjs.org/pdf-lib/-/pdf-lib-{PDF_LIB}.tgz", PDF_LIB_SHA)
    with tarfile.open(pdf) as package:
        (runtime / "pdf-lib.min.js").write_bytes(package.extractfile("package/dist/pdf-lib.min.js").read())
        (runtime / "pdf-lib-LICENSE.md").write_bytes(package.extractfile("package/LICENSE.md").read())
    (runtime / "NOTICE.txt").write_text(
        f"Pyodide {PYODIDE} (MPL 2.0) source: https://github.com/pyodide/pyodide/tree/{PYODIDE}\n"
        "Jinja2 and MarkupSafe license files are included in their respective wheel archives.\n"
        f"pdf-lib {PDF_LIB}: see pdf-lib-LICENSE.md\n",
        encoding="utf-8",
    )


def package_app(runtime: Path) -> None:
    # Explicit allowlist. Never include caches, exports, jobs or uploaded data.
    modules = (
        "__init__", "company_search", "deck", "deck_charts", "deck_theme", "deck_data",
        "mainland", "hk_quarters", "us_quarters", "quarter_facts", "seed_data", "official_fixtures",
    )
    files = [
        "app/__init__.py", "app/config.py", "app/static/deck.css",
        "app/templates/deck.html", "app/templates/deck_cover_art.html",
        "app/data/company_aliases.csv", "app/data/sec_companies.csv", "app/data/china_companies.csv",
        "app/data/brands_us.csv", "app/data/brands_asia.csv",
        *(f"app/services/{name}.py" for name in modules),
    ]
    with zipfile.ZipFile(runtime / "studio.zip", "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name in files:
            archive.write(ROOT / name, name)
        archive.write(ROOT / "scripts/browser_report.py", "browser_report.py")


def main() -> None:
    runtime = SITE / "runtime"
    package_runtime(runtime)
    package_app(runtime)
    shutil.copyfile(ROOT / "pages/worker.js", SITE / "worker.js")


if __name__ == "__main__":
    main()
