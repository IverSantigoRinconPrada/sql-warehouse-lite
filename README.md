# sql-warehouse-lite

[![CI](https://github.com/IverSantigoRinconPrada/sql-warehouse-lite/actions/workflows/ci.yml/badge.svg)](https://github.com/IverSantigoRinconPrada/sql-warehouse-lite/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Tests](https://img.shields.io/badge/tests-pytest-brightgreen.svg)](#testing)
![Version](https://img.shields.io/badge/version-0.1.0-blue.svg)
![Database](https://img.shields.io/badge/database-SQLite-003B57?logo=sqlite&logoColor=white)

A complete, dependency-light **layered data warehouse in a single SQLite file**, built with Python, pandas and sqlite3. It loads dirty CSV sales data through raw → staging → star-schema layers, runs data-quality checks, answers SQL KPI queries, and exports a formatted Excel report — fully offline and idempotently.

Author: **Iver Santiago Rincon Prada** · Version **0.1.0** · License MIT

## Features

- **Layered warehouse in one file** — `raw_*` (as loaded, plus `_row_hash`), cleaned `stg_*`, dimensions `dim_customer` / `dim_product` / `dim_date`, and `fact_sales`.
- **Dirty-data handling** — trims whitespace, parses mixed date formats to ISO `YYYY-MM-DD`, coerces currency strings (`$1,200.00`) to numbers, lower-cases emails, flags invalid emails, and deduplicates by natural key.
- **Idempotent incremental loads** — SHA-256 row hashes make re-runs safe: raw rows and facts already present are skipped, never duplicated. Every run is logged to `dq_runs`.
- **Star schema facts** — order-item grain joined to customers and products; `revenue = quantity × unit_price`, `cost = quantity × unit_cost`, plus `gross_profit` and `margin_pct`.
- **Data-quality checks** — null PKs, orphan fact foreign keys, orphan staging order items/orders, negative revenue/quantity (including null/zero/negative staging quantities), null revenue, duplicate fact hashes, invalid staging dates and invalid customer emails, persisted to `dq_checks`. A check whose SQL cannot run is reported `FAIL` with the error in its details — never a silent pass.
- **SQL KPIs** — revenue by month, revenue by category, top customers, and gross margin % — also exported as a formatted `.xlsx` (KPI_Monthly, KPI_Category, Top_Customers, DQ_Checks).
- **CLI + library** — `warehouse-lite run|report|demo` commands and a simple Python API (`run_pipeline`, `run_quality_checks`, KPI functions).

## Architecture

```
CSV sources (customers, products, orders, order_items)
        │
        ▼
┌─────────────────────────────────────────────────────────────┐
│ raw_customers / raw_products / raw_orders / raw_order_items │
│   as loaded (TEXT) + _row_hash (SHA-256) + _loaded_at       │
│   INSERT OR IGNORE  →  duplicates skipped                   │
└──────────────────────────────┬──────────────────────────────┘
                               ▼  cleaning: trim, ISO dates,
┌─────────────────────────────────────────────────────────────┐
│ stg_customers / stg_products / stg_orders / stg_order_items │
│   typed, deduplicated, email validity flag                  │
└──────────────────────────────┬──────────────────────────────┘
                               ▼
┌─────────────────────────────────────────────────────────────┐
│ dim_customer · dim_product · dim_date (YYYYMMDD key)        │
│ fact_sales  revenue / cost / gross_profit / margin_pct      │
│   INSERT OR IGNORE on _row_hash  →  idempotent facts        │
└──────────────────────────────┬──────────────────────────────┘
                               ▼
        KPI_marts (SQL) · dq_checks · dq_runs · report.xlsx
```

| Layer | Tables | Purpose |
|---|---|---|
| Raw | `raw_customers`, `raw_products`, `raw_orders`, `raw_order_items` | Source data as loaded, hash-deduplicated |
| Staging | `stg_customers`, `stg_products`, `stg_orders`, `stg_order_items` | Cleaned, typed, deduplicated |
| Dimensions | `dim_customer`, `dim_product`, `dim_date` | Star-schema dimensions |
| Fact | `fact_sales` | Order-item grain sales measures |
| Governance | `dq_runs`, `dq_checks` | Run log and quality-check results |

## Quickstart

```bash
# 1. Create and activate a virtual environment
python -m venv .venv
# Windows: .venv\Scripts\activate   |   macOS/Linux: source .venv/bin/activate

# 2. Install runtime + test dependencies and the package itself
pip install -r requirements.txt pytest
pip install -e .

# 3. Generate dirty 2026 sample data and run the offline demo
python examples/generate_sample_data.py          # writes examples/data/*.csv
warehouse-lite demo                              # ETL + quality + report.xlsx (runs ETL twice)

# — or step by step —
warehouse-lite run --data examples/data --db warehouse.db
warehouse-lite report --db warehouse.db --output report.xlsx
```

Running the pipeline a second time on the same files is safe and incremental: `rows_loaded = 0`, `facts_inserted = 0`, and the fact count is unchanged.

### Python API

```python
from warehouse_lite import connect, run_pipeline, run_quality_checks
from warehouse_lite.etl import get_kpi_by_month, get_gross_margin_pct

report = run_pipeline("warehouse.db", "examples/data")
print(report["rows_loaded"], report["facts_total"], report["gross_margin_pct"])

conn = connect("warehouse.db")
checks = run_quality_checks(conn)          # persisted to dq_checks
monthly = get_kpi_by_month(conn)           # pandas DataFrame
margin_pct = get_gross_margin_pct(conn)
conn.close()
```

## KPI queries

| KPI | SQL / function | Grain |
|---|---|---|
| Revenue by month | `get_kpi_by_month` | year-month (`dim_date`) |
| Revenue by category | `get_kpi_by_category` | category × sub-category |
| Top customers | `get_top_customers(limit=10)` | customer, ordered by revenue |
| Gross margin % | `get_gross_margin_pct` | `SUM(gross_profit) / SUM(revenue) × 100` |

Example (revenue by month):

```sql
SELECT d.year, d.month, d.month_name,
       COUNT(DISTINCT f.order_id) AS orders,
       ROUND(SUM(f.revenue), 2) AS revenue,
       ROUND(SUM(f.gross_profit) * 100.0 / SUM(f.revenue), 2) AS margin_pct
FROM fact_sales f JOIN dim_date d ON d.date_key = f.date_key
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;
```

## Data quality

`run_quality_checks(conn)` runs 16 checks — null PKs in dimensions/facts, orphan fact FKs (customer/product/date), orphan staging order items (missing order/product) and staging orders (missing customer), negative revenue, negative quantity in facts, null/zero/negative quantity in staging, null revenue, duplicate fact hashes, invalid staging dates, and invalid customer emails — and persists each result (`PASS`/`FAIL`, failed/total rows, details, timestamp) to `dq_checks`. The pipeline runs them automatically at the end of every run.

## Edge-case handling

- **Missing input file** — if a CSV named in `data_dir` is absent, the pipeline raises `FileNotFoundError` naming the exact file (the CLI prints `error: …` and exits `2`). A completely empty (zero-byte) file raises `ValueError` naming the file.
- **Empty CSV (header only)** — loads 0 rows; the pipeline still succeeds with zeroed counts and KPIs.
- **Malformed amounts/dates** — unparseable amounts/dates (`abc`, `N/A`, `2026-99-99`, empty) coerce to NaN/NaT in staging instead of crashing; affected lines are excluded from `fact_sales` and counted in `facts_excluded`.
- **Orphan order items** — items whose order, product, or (via the order) customer is missing are excluded from facts and reported as `orphan_order_items` plus a per-reason breakdown in `facts_excluded_by_reason` (missing_order / missing_product / missing_customer) and by the staging orphan DQ checks. Reasons overlap, so they do not sum to `facts_excluded`.
- **Negative/zero quantity** — quantity `<= 0` (zero, negative, or unparseable) is excluded from facts: returns/negative quantities are not loaded as sales. The DQ check `nonpositive_quantity_staging` surfaces them. `unit_price`/`unit_cost` must be `>= 0` (zero price is allowed and yields zero revenue for that line; negative/unparseable amounts are excluded).

## Sample data

`examples/generate_sample_data.py` writes deterministic **dirty 2026** CSVs: exact and whitespace-variant duplicate rows, mixed date formats (`2026-01-15`, `03/05/2026`, `Feb 12, 2026`), invalid dates (`2026-99-99`, `not-a-date`), invalid emails, currency-formatted amounts, and bad amounts/quantities (`abc`, `N/A`, negative quantities). Rows that cannot become valid facts are excluded and counted in the report (`facts_excluded`) and surfaced by the DQ checks.

## Testing

```bash
pip install -r requirements.txt pytest
pip install -e .
pytest -q
```

The test suite is fully offline: it builds small 2026 fixtures in temporary directories, verifies cleaning rules, layer contents, fact math, KPI SQL, quality-check detection (negative revenue, orphan FKs, bad dates/emails), Excel report sheets/formatting, pipeline idempotency (re-runs load and insert nothing), and audit edge cases (missing/header-only/zero-byte inputs, malformed amounts/dates, orphan order items, and negative/zero quantities — see *Edge-case handling* above).

## Project structure

```
sql-warehouse-lite/
├── src/warehouse_lite/
│   ├── __init__.py    # package exports, __version__
│   ├── etl.py         # raw -> staging -> dims/fact pipeline, KPI SQL, sample data
│   ├── quality.py     # data-quality checks persisted to dq_checks
│   └── cli.py         # warehouse-lite run / report / demo
├── tests/             # pytest suite (offline)
├── examples/
│   ├── generate_sample_data.py
│   └── run_demo.py
├── pyproject.toml
├── requirements.txt
├── LICENSE
└── README.md
```

## License

MIT © 2026 Iver Santiago Rincon Prada — see [LICENSE](LICENSE).
