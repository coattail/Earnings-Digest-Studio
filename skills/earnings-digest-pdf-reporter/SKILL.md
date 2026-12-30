---
name: earnings-digest-pdf-reporter
description: Generate Chinese 16:9 earnings PDFs and standalone HTML for a company name or ticker and calendar quarter using Earnings Digest Studio. Covers US, mainland Chinese and Hong Kong equities plus custom CSVs.
---

# Earnings Digest PDF Reporter

Run the included script with a company and a calendar quarter. Use its report paths and diagnostics. Run the script from an updated checkout or supply its location with `--project-root` or `EARNINGS_DIGEST_STUDIO_ROOT`.

```bash
python3 skills/earnings-digest-pdf-reporter/scripts/create_pdf_report.py \
  --company "英伟达" --quarter "2025Q4"
```

Use `--csv PATH` for a specific company's user-provided quarterly values. Use `--classic` or `--manual-transcript-upload-id ID` only for the classic IR pipeline. The latter requires a prior upload to the same local database.

Report the PDF and HTML paths. The URL paths require a running local server. When a company or quarter cannot be resolved, surface the actual diagnostic and any suggestions. Never substitute a different period. Do not infer coverage from a ticker match.

For background jobs read [the API contract](references/api-contract.md).
