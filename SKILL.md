---
name: sql-warehouse-lite
description: Build a single-file SQLite layered data warehouse (raw to staging to star schema) from dirty CSV sales data with hash-based incremental loads, data-quality checks, SQL KPI marts and an Excel report. Use for small analytical warehouses and repeatable ETL.
---

# sql-warehouse-lite — SKILL

Single-file SQLite layered warehouse ETL (raw → staging → star schema) in Python/pandas/sqlite3. Author: Iver Santiago Rincon Prada, v0.1.0.

## Use it when
- You need a small, inspectable warehouse in one `.db` file from CSV sales data.
- You need idempotent incremental loads, data-quality checks, KPI SQL, or an Excel KPI report — offline.

## Commands
```bash
pip install -r requirements.txt pytest && pip install -e .
warehouse-lite demo                                      # offline E2E (data + ETL x2 + report.xlsx)
warehouse-lite run --data examples/data --db warehouse.db
warehouse-lite report --db warehouse.db --output report.xlsx
pytest -q
```

## Python API
```python
from warehouse_lite import run_pipeline, run_quality_checks, connect
from warehouse_lite.etl import get_kpi_by_month, get_kpi_by_category, get_top_customers, get_gross_margin_pct

report = run_pipeline("warehouse.db", "examples/data")   # dict: rows_loaded/skipped, facts_*, KPIs
conn = connect("warehouse.db"); checks = run_quality_checks(conn); conn.close()
```

## Layers / tables
`raw_*` (as loaded + `_row_hash`) → `stg_*` (trimmed, ISO dates, numeric, deduped) → `dim_customer`, `dim_product`, `dim_date`, `fact_sales` (order-item grain; revenue = qty×price) → `dq_runs`, `dq_checks`.

## Rules
- Idempotency is hash-based (`INSERT OR IGNORE` on `_row_hash`): re-running on the same files loads/inserts 0 rows.
- Never edit facts by hand to "fix" data — fix the source CSV or staging logic and re-run.
- Sample/test data is always 2026 and intentionally dirty (duplicates, bad dates/emails/amounts).
