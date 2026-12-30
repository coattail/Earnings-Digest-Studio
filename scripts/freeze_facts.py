"""Build compact offline examples from unmodified local SEC Companyfacts files."""

import gzip
import json
import sys
from pathlib import Path

from app.services.quarter_facts import extract_quarters


def freeze(source: Path) -> None:
    target = Path(__file__).resolve().parents[1] / "app/data/quarters"
    target.mkdir(exist_ok=True)
    for path in sorted(source.glob("*-companyfacts.json")):
        payload = json.loads(path.read_text())
        rows = extract_quarters(payload)
        if not rows:
            continue
        cik = str(payload["cik"]).zfill(10)
        if not cik.isdecimal() or len(cik) != 10:
            raise ValueError(path.name)
        packed = json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()
        (target / (cik + ".json.gz")).write_bytes(gzip.compress(packed, mtime=0))
        print(path.name, len(rows), rows[-1]["period"])


if __name__ == "__main__":
    freeze(Path(sys.argv[1]))
