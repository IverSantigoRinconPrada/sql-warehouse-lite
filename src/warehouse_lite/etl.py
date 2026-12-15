"""Single-file SQLite layered warehouse ETL: raw -> staging -> star schema.

Layers stored in one SQLite database:
  raw_*      -- data exactly as loaded from CSV, plus _row_hash
  stg_*      -- cleaned / typed / deduplicated staging tables
  dim_*      -- dimensions (customer, product, date)
  fact_sales -- sales fact at order-item grain
  dq_runs    -- one row per pipeline run
"""
from __future__ import annotations

import hashlib
import re
import sqlite3
import sys
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

__all__ = [
    "run_pipeline",
    "compute_row_hash",
    "clean_numeric_series",
    "clean_date_series",
    "is_valid_email",
    "get_kpi_by_month",
    "get_kpi_by_category",
    "get_top_customers",
    "get_gross_margin_pct",
    "kpi_by_month",
    "kpi_by_category",
    "top_customers",
    "gross_margin_pct",
    "write_sample_data",
    "connect",
]

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

EXPECTED_COLUMNS = {
    "customers": ["customer_id", "customer_name", "email", "city", "country", "segment"],
    "products": ["product_id", "product_name", "category", "sub_category", "unit_cost"],
    "orders": ["order_id", "customer_id", "order_date", "status"],
    "order_items": ["order_id", "order_item_id", "product_id", "quantity", "unit_price"],
}

_RAW_TABLES = {
    "customers": "raw_customers",
    "products": "raw_products",
    "orders": "raw_orders",
    "order_items": "raw_order_items",
}

_SCHEMA = [
    """CREATE TABLE IF NOT EXISTS raw_customers (
        customer_id TEXT, customer_name TEXT, email TEXT, city TEXT,
        country TEXT, segment TEXT, _row_hash TEXT UNIQUE NOT NULL, _loaded_at TEXT)""",
    """CREATE TABLE IF NOT EXISTS raw_products (
        product_id TEXT, product_name TEXT, category TEXT, sub_category TEXT,
        unit_cost TEXT, _row_hash TEXT UNIQUE NOT NULL, _loaded_at TEXT)""",
    """CREATE TABLE IF NOT EXISTS raw_orders (
        order_id TEXT, customer_id TEXT, order_date TEXT, status TEXT,
        _row_hash TEXT UNIQUE NOT NULL, _loaded_at TEXT)""",
    """CREATE TABLE IF NOT EXISTS raw_order_items (
        order_id TEXT, order_item_id TEXT, product_id TEXT, quantity TEXT,
        unit_price TEXT, _row_hash TEXT UNIQUE NOT NULL, _loaded_at TEXT)""",
    """CREATE TABLE IF NOT EXISTS stg_customers (
        customer_id TEXT PRIMARY KEY, customer_name TEXT, email TEXT, city TEXT,
        country TEXT, segment TEXT, is_valid_email INTEGER NOT NULL DEFAULT 0,
        _row_hash TEXT UNIQUE NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS stg_products (
        product_id TEXT PRIMARY KEY, product_name TEXT, category TEXT,
        sub_category TEXT, unit_cost REAL, _row_hash TEXT UNIQUE NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS stg_orders (
        order_id TEXT PRIMARY KEY, customer_id TEXT, order_date TEXT,
        status TEXT, _row_hash TEXT UNIQUE NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS stg_order_items (
        order_id TEXT NOT NULL, order_item_id TEXT NOT NULL, product_id TEXT,
        quantity REAL, unit_price REAL, _row_hash TEXT UNIQUE NOT NULL,
        PRIMARY KEY (order_id, order_item_id))""",
    """CREATE TABLE IF NOT EXISTS dim_customer (
        customer_id TEXT PRIMARY KEY, customer_name TEXT, email TEXT, city TEXT,
        country TEXT, segment TEXT, is_valid_email INTEGER NOT NULL DEFAULT 0)""",
    """CREATE TABLE IF NOT EXISTS dim_product (
        product_id TEXT PRIMARY KEY, product_name TEXT, category TEXT,
        sub_category TEXT, unit_cost REAL)""",
    """CREATE TABLE IF NOT EXISTS dim_date (
        date_key INTEGER PRIMARY KEY, full_date TEXT UNIQUE NOT NULL,
        year INTEGER NOT NULL, month INTEGER NOT NULL, month_name TEXT NOT NULL,
        quarter INTEGER NOT NULL, day INTEGER NOT NULL, weekday_name TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS fact_sales (
        fact_id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_id TEXT NOT NULL, order_item_id TEXT NOT NULL,
        customer_id TEXT NOT NULL, product_id TEXT NOT NULL,
        date_key INTEGER NOT NULL, order_date TEXT NOT NULL,
        quantity REAL NOT NULL, unit_price REAL NOT NULL, unit_cost REAL NOT NULL,
        revenue REAL NOT NULL, cost REAL NOT NULL, gross_profit REAL NOT NULL,
        margin_pct REAL NOT NULL, _row_hash TEXT UNIQUE NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS dq_runs (
        run_id INTEGER PRIMARY KEY AUTOINCREMENT, started_at TEXT, finished_at TEXT,
        rows_loaded INTEGER NOT NULL DEFAULT 0, rows_skipped INTEGER NOT NULL DEFAULT 0,
        facts_inserted INTEGER NOT NULL DEFAULT 0, facts_skipped INTEGER NOT NULL DEFAULT 0,
        facts_total INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'success')""",
    """CREATE TABLE IF NOT EXISTS dq_checks (
        check_id INTEGER PRIMARY KEY AUTOINCREMENT, check_name TEXT NOT NULL,
        status TEXT NOT NULL, failed_rows INTEGER NOT NULL, total_rows INTEGER NOT NULL,
        details TEXT, checked_at TEXT)""",
    "CREATE INDEX IF NOT EXISTS idx_fact_customer ON fact_sales(customer_id)",
    "CREATE INDEX IF NOT EXISTS idx_fact_product ON fact_sales(product_id)",
    "CREATE INDEX IF NOT EXISTS idx_fact_date ON fact_sales(date_key)",
    "CREATE INDEX IF NOT EXISTS idx_fact_hash ON fact_sales(_row_hash)",
]


def connect(db_path: str | Path) -> sqlite3.Connection:
    """Open a SQLite connection. The caller owns it and must close it.

    Note that ``with connect(...) as conn:`` does NOT close a sqlite3
    connection (its context manager only commits/rolls back a transaction).
    Use ``with closing(connect(...)) as conn:`` or an explicit ``close()``
    in a ``finally`` block.
    """
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    return conn


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def is_valid_email(value) -> bool:
    if value is None:
        return False
    text = str(value).strip().lower()
    return bool(_EMAIL_RE.match(text))


def compute_row_hash(values) -> str:
    """Deterministic SHA-256 hash of a row's string values (in column order)."""
    parts = []
    for v in values:
        if v is None:
            parts.append("")
        elif isinstance(v, float) and pd.isna(v):
            parts.append("")
        else:
            parts.append(str(v))
    return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()


def clean_numeric_series(series: pd.Series) -> pd.Series:
    """Coerce currency-like / dirty numeric strings to float; bad values -> NaN."""
    cleaned = (
        series.astype("string")
        .str.strip()
        .str.replace("$", "", regex=False)
        .str.replace(",", "", regex=False)
        .str.replace("%", "", regex=False)
    )
    return pd.to_numeric(cleaned, errors="coerce")


def clean_date_series(series: pd.Series) -> pd.Series:
    """Parse mixed-format dates; return pandas datetime (NaT when invalid)."""
    text = series.astype("string").str.strip()
    text = text.replace({"": pd.NA, "nan": pd.NA, "NaT": pd.NA, "<NA>": pd.NA})
    try:
        return pd.to_datetime(text, errors="coerce", format="mixed", dayfirst=False)
    except (TypeError, ValueError):
        # Fallback for pandas versions without format="mixed": same coercion
        # (invalid dates -> NaT), just without per-element format inference.
        return pd.to_datetime(text, errors="coerce", dayfirst=False)


def _trim_frame(df: pd.DataFrame, columns) -> pd.DataFrame:
    out = df.copy()
    for col in columns:
        if col in out.columns:
            out[col] = out[col].astype("string").str.strip()
    return out


def _create_schema(conn: sqlite3.Connection) -> None:
    for stmt in _SCHEMA:
        conn.execute(stmt)
    conn.commit()


def _load_raw(conn, data_dir: Path) -> dict:
    loaded_at = _now_iso()
    stats = {}
    total_loaded = 0
    total_skipped = 0
    for source, table in _RAW_TABLES.items():
        path = data_dir / f"{source}.csv"
        if not path.exists():
            raise FileNotFoundError(f"Missing source file: {path}")
        try:
            df = pd.read_csv(path, dtype=str, keep_default_na=False)
        except pd.errors.EmptyDataError as exc:
            # Zero-byte file (not even a header): name the file instead of
            # surfacing pandas' bare "No columns to parse from file".
            # A header-only CSV is valid and loads 0 rows (handled below).
            raise ValueError(f"{path.name} is empty (no header row): {path}") from exc
        missing = [c for c in EXPECTED_COLUMNS[source] if c not in df.columns]
        if missing:
            raise ValueError(f"{path.name} missing columns: {missing}")
        df = df[EXPECTED_COLUMNS[source]]
        cols = EXPECTED_COLUMNS[source] + ["_row_hash", "_loaded_at"]
        placeholders = ",".join("?" * len(cols))
        sql = f"INSERT OR IGNORE INTO {table} ({','.join(cols)}) VALUES ({placeholders})"
        loaded = 0
        skipped = 0
        for _, row in df.iterrows():
            row_hash = compute_row_hash([row[c] for c in EXPECTED_COLUMNS[source]])
            cur = conn.execute(sql, tuple(row[c] for c in EXPECTED_COLUMNS[source]) + (row_hash, loaded_at))
            if cur.rowcount == 1:
                loaded += 1
            else:
                skipped += 1
        conn.commit()
        stats[source] = {"rows_loaded": loaded, "rows_skipped": skipped, "rows_total": int(len(df))}
        total_loaded += loaded
        total_skipped += skipped
    stats["total_loaded"] = total_loaded
    stats["total_skipped"] = total_skipped
    return stats


def _rebuild_staging(conn) -> dict:
    # --- customers ---
    raw = pd.read_sql_query("SELECT * FROM raw_customers ORDER BY rowid", conn, dtype=str)
    for col in EXPECTED_COLUMNS["customers"]:
        raw[col] = raw[col].fillna("").astype("string").str.strip()
    cust = raw[EXPECTED_COLUMNS["customers"]].copy()
    cust["email"] = cust["email"].str.lower()
    cust = cust[cust["customer_id"].notna() & (cust["customer_id"] != "")]
    cust = cust.drop_duplicates(subset=["customer_id"], keep="first")
    cust["is_valid_email"] = cust["email"].map(lambda v: 1 if is_valid_email(v) else 0).astype(int)
    cust["_row_hash"] = [compute_row_hash(r) for r in cust[EXPECTED_COLUMNS["customers"]].itertuples(index=False, name=None)]
    cust = cust.drop_duplicates(subset=["_row_hash"], keep="first")
    conn.execute("DELETE FROM stg_customers")
    cust.to_sql("stg_customers", conn, if_exists="append", index=False)

    # --- products ---
    raw = pd.read_sql_query("SELECT * FROM raw_products ORDER BY rowid", conn, dtype=str)
    prod = _trim_frame(raw.fillna(""), EXPECTED_COLUMNS["products"])[EXPECTED_COLUMNS["products"]].copy()
    prod["unit_cost"] = clean_numeric_series(prod["unit_cost"])
    prod = prod[prod["product_id"].notna() & (prod["product_id"] != "")]
    prod = prod.drop_duplicates(subset=["product_id"], keep="first")
    prod["_row_hash"] = [
        compute_row_hash([r.product_id, r.product_name, r.category, r.sub_category, r.unit_cost])
        for r in prod.itertuples(index=False)
    ]
    prod = prod.drop_duplicates(subset=["_row_hash"], keep="first")
    conn.execute("DELETE FROM stg_products")
    prod.to_sql("stg_products", conn, if_exists="append", index=False)

    # --- orders ---
    raw = pd.read_sql_query("SELECT * FROM raw_orders ORDER BY rowid", conn, dtype=str)
    orders = _trim_frame(raw.fillna(""), EXPECTED_COLUMNS["orders"])[EXPECTED_COLUMNS["orders"]].copy()
    parsed = clean_date_series(orders["order_date"])
    orders["order_date"] = parsed.dt.strftime("%Y-%m-%d")
    orders = orders[orders["order_id"].notna() & (orders["order_id"] != "")]
    # Prefer the first row per order_id, but prefer a valid date within duplicates.
    orders["_has_date"] = orders["order_date"].notna().astype(int)
    orders = (
        orders.sort_values(["order_id", "_has_date"], ascending=[True, False], kind="mergesort")
        .drop_duplicates(subset=["order_id"], keep="first")
        .sort_index()
    )
    orders["_row_hash"] = [
        compute_row_hash([r.order_id, r.customer_id, r.order_date, r.status])
        for r in orders.itertuples(index=False)
    ]
    orders = orders.drop(columns=["_has_date"]).drop_duplicates(subset=["_row_hash"], keep="first")
    conn.execute("DELETE FROM stg_orders")
    orders.to_sql("stg_orders", conn, if_exists="append", index=False)

    # --- order items ---
    raw = pd.read_sql_query("SELECT * FROM raw_order_items ORDER BY rowid", conn, dtype=str)
    items = _trim_frame(raw.fillna(""), EXPECTED_COLUMNS["order_items"])[EXPECTED_COLUMNS["order_items"]].copy()
    items["quantity"] = clean_numeric_series(items["quantity"])
    items["unit_price"] = clean_numeric_series(items["unit_price"])
    items = items[
        items["order_id"].notna() & (items["order_id"] != "")
        & items["order_item_id"].notna() & (items["order_item_id"] != "")
    ]
    items = items.drop_duplicates(subset=["order_id", "order_item_id", "product_id", "quantity", "unit_price"], keep="first")
    items = items.drop_duplicates(subset=["order_id", "order_item_id"], keep="first")
    items["_row_hash"] = [
        compute_row_hash([r.order_id, r.order_item_id, r.product_id, r.quantity, r.unit_price])
        for r in items.itertuples(index=False)
    ]
    conn.execute("DELETE FROM stg_order_items")
    items.to_sql("stg_order_items", conn, if_exists="append", index=False)
    conn.commit()
    return {
        "stg_customers": int(len(cust)),
        "stg_products": int(len(prod)),
        "stg_orders": int(len(orders)),
        "stg_order_items": int(len(items)),
    }


def _rebuild_dims(conn) -> dict:
    conn.execute(
        """INSERT OR REPLACE INTO dim_customer
           (customer_id, customer_name, email, city, country, segment, is_valid_email)
           SELECT customer_id, customer_name, email, city, country, segment, is_valid_email
           FROM stg_customers"""
    )
    conn.execute(
        """INSERT OR REPLACE INTO dim_product
           (product_id, product_name, category, sub_category, unit_cost)
           SELECT product_id, product_name, category, sub_category, unit_cost FROM stg_products"""
    )
    dates = pd.read_sql_query(
        "SELECT DISTINCT order_date FROM stg_orders WHERE order_date IS NOT NULL ORDER BY order_date", conn
    )
    conn.execute("DELETE FROM dim_date")
    if not dates.empty:
        parsed = pd.to_datetime(dates["order_date"], format="%Y-%m-%d")
        dim_date = pd.DataFrame({
            "date_key": [int(d.strftime("%Y%m%d")) for d in parsed],
            "full_date": [d.strftime("%Y-%m-%d") for d in parsed],
            "year": parsed.dt.year.astype(int),
            "month": parsed.dt.month.astype(int),
            "month_name": parsed.dt.strftime("%B"),
            "quarter": parsed.dt.quarter.astype(int),
            "day": parsed.dt.day.astype(int),
            "weekday_name": parsed.dt.strftime("%A"),
        })
        dim_date.to_sql("dim_date", conn, if_exists="append", index=False)
    conn.commit()
    counts = {}
    for t in ("dim_customer", "dim_product", "dim_date"):
        counts[t] = int(conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
    return counts


_FACT_QUERY = """
SELECT oi.order_id, oi.order_item_id, o.customer_id, oi.product_id,
       o.order_date, oi.quantity, oi.unit_price, p.unit_cost
FROM stg_order_items oi
JOIN stg_orders o ON o.order_id = oi.order_id
JOIN stg_customers c ON c.customer_id = o.customer_id
JOIN stg_products p ON p.product_id = oi.product_id
WHERE o.order_date IS NOT NULL
  AND oi.quantity IS NOT NULL AND oi.quantity > 0
  AND oi.unit_price IS NOT NULL AND oi.unit_price >= 0
  AND p.unit_cost IS NOT NULL AND p.unit_cost >= 0
ORDER BY oi.order_id, oi.order_item_id
"""


def _excluded_breakdown(conn) -> dict:
    """Count staging order items excluded from facts, by reason.

    Reasons overlap (one item can be, e.g., both an orphan and have a bad
    quantity), so the values do not sum to ``facts_excluded``; that total is
    ``stg_order_items`` count minus the fact-candidate count.
    ``orphan_order_items`` is the distinct number of staging items whose
    order, product, or (via the order) customer is missing.
    """
    def count(sql: str) -> int:
        return int(conn.execute(sql).fetchone()[0])

    return {
        "missing_order": count(
            "SELECT COUNT(*) FROM stg_order_items oi"
            " LEFT JOIN stg_orders o ON o.order_id = oi.order_id"
            " WHERE o.order_id IS NULL"
        ),
        "missing_product": count(
            "SELECT COUNT(*) FROM stg_order_items oi"
            " LEFT JOIN stg_products p ON p.product_id = oi.product_id"
            " WHERE p.product_id IS NULL"
        ),
        "missing_customer": count(
            "SELECT COUNT(*) FROM stg_order_items oi"
            " JOIN stg_orders o ON o.order_id = oi.order_id"
            " LEFT JOIN stg_customers c ON c.customer_id = o.customer_id"
            " WHERE c.customer_id IS NULL"
        ),
        "invalid_date": count(
            "SELECT COUNT(*) FROM stg_order_items oi"
            " JOIN stg_orders o ON o.order_id = oi.order_id"
            " WHERE o.order_date IS NULL"
        ),
        "invalid_quantity": count(
            "SELECT COUNT(*) FROM stg_order_items"
            " WHERE quantity IS NULL OR quantity <= 0"
        ),
        "invalid_unit_price": count(
            "SELECT COUNT(*) FROM stg_order_items"
            " WHERE unit_price IS NULL OR unit_price < 0"
        ),
        "invalid_unit_cost": count(
            "SELECT COUNT(*) FROM stg_order_items oi"
            " JOIN stg_products p ON p.product_id = oi.product_id"
            " WHERE p.unit_cost IS NULL OR p.unit_cost < 0"
        ),
        "orphan_order_items": count(
            "SELECT COUNT(*) FROM stg_order_items oi"
            " LEFT JOIN stg_orders o ON o.order_id = oi.order_id"
            " LEFT JOIN stg_products p ON p.product_id = oi.product_id"
            " LEFT JOIN stg_customers c ON c.customer_id = o.customer_id"
            " WHERE o.order_id IS NULL OR p.product_id IS NULL"
            " OR c.customer_id IS NULL"
        ),
    }


def _load_facts(conn) -> dict:
    df = pd.read_sql_query(_FACT_QUERY, conn)
    candidate_count = int(conn.execute("SELECT COUNT(*) FROM stg_order_items").fetchone()[0])
    breakdown = _excluded_breakdown(conn)
    inserted = 0
    skipped = 0
    sql = """INSERT OR IGNORE INTO fact_sales
        (order_id, order_item_id, customer_id, product_id, date_key, order_date,
         quantity, unit_price, unit_cost, revenue, cost, gross_profit, margin_pct, _row_hash)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)"""
    for r in df.itertuples(index=False):
        revenue = float(r.quantity) * float(r.unit_price)
        cost = float(r.quantity) * float(r.unit_cost)
        gross_profit = revenue - cost
        margin_pct = (gross_profit / revenue * 100.0) if revenue else 0.0
        date_key = int(str(r.order_date).replace("-", ""))
        row_hash = compute_row_hash([
            r.order_id, r.order_item_id, r.customer_id, r.product_id,
            r.order_date, r.quantity, r.unit_price, r.unit_cost,
        ])
        cur = conn.execute(sql, (
            r.order_id, r.order_item_id, r.customer_id, r.product_id, date_key,
            r.order_date, float(r.quantity), float(r.unit_price), float(r.unit_cost),
            revenue, cost, gross_profit, margin_pct, row_hash,
        ))
        if cur.rowcount == 1:
            inserted += 1
        else:
            skipped += 1
    conn.commit()
    total = int(conn.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0])
    return {
        "facts_inserted": inserted,
        "facts_skipped": skipped,
        "facts_total": total,
        "facts_candidate_rows": int(len(df)),
        "facts_excluded": candidate_count - int(len(df)),
        "orphan_order_items": breakdown["orphan_order_items"],
        "facts_excluded_by_reason": breakdown,
    }


# ----------------------------------------------------------------------
# KPI queries
# ----------------------------------------------------------------------
def get_kpi_by_month(conn) -> pd.DataFrame:
    return pd.read_sql_query(
        """SELECT d.year AS year, d.month AS month,
                  printf('%04d-%02d', d.year, d.month) AS month_key,
                  d.month_name AS month_name,
                  COUNT(*) AS order_lines,
                  COUNT(DISTINCT f.order_id) AS orders,
                  ROUND(SUM(f.revenue), 2) AS revenue,
                  ROUND(SUM(f.cost), 2) AS cost,
                  ROUND(SUM(f.gross_profit), 2) AS gross_profit,
                  CASE WHEN SUM(f.revenue) > 0
                       THEN ROUND(SUM(f.gross_profit) * 100.0 / SUM(f.revenue), 2)
                       ELSE 0 END AS margin_pct
           FROM fact_sales f JOIN dim_date d ON d.date_key = f.date_key
           GROUP BY d.year, d.month, d.month_name
           ORDER BY d.year, d.month""",
        conn,
    )


def get_kpi_by_category(conn) -> pd.DataFrame:
    return pd.read_sql_query(
        """SELECT p.category AS category, p.sub_category AS sub_category,
                  COUNT(*) AS order_lines,
                  ROUND(SUM(f.revenue), 2) AS revenue,
                  ROUND(SUM(f.cost), 2) AS cost,
                  ROUND(SUM(f.gross_profit), 2) AS gross_profit,
                  CASE WHEN SUM(f.revenue) > 0
                       THEN ROUND(SUM(f.gross_profit) * 100.0 / SUM(f.revenue), 2)
                       ELSE 0 END AS margin_pct
           FROM fact_sales f JOIN dim_product p ON p.product_id = f.product_id
           GROUP BY p.category, p.sub_category
           ORDER BY revenue DESC""",
        conn,
    )


def get_top_customers(conn, limit: int = 10) -> pd.DataFrame:
    return pd.read_sql_query(
        """SELECT f.customer_id AS customer_id, c.customer_name AS customer_name,
                  COALESCE(c.city, '') AS city, COALESCE(c.segment, '') AS segment,
                  COUNT(DISTINCT f.order_id) AS orders,
                  COUNT(*) AS order_lines,
                  ROUND(SUM(f.revenue), 2) AS revenue
           FROM fact_sales f
           JOIN dim_customer c ON c.customer_id = f.customer_id
           GROUP BY f.customer_id, c.customer_name, c.city, c.segment
           ORDER BY revenue DESC
           LIMIT ?""",
        conn,
        params=(int(limit),),
    )


def get_gross_margin_pct(conn) -> float:
    row = conn.execute(
        "SELECT COALESCE(SUM(revenue),0) AS rev, COALESCE(SUM(gross_profit),0) AS gp FROM fact_sales"
    ).fetchone()
    # sqlite3.Row supports mapping / index access; plain tuples support index.
    revenue = float(row[0])
    gross_profit = float(row[1])
    if revenue == 0:
        return 0.0
    return round(gross_profit * 100.0 / revenue, 2)


kpi_by_month = get_kpi_by_month
kpi_by_category = get_kpi_by_category
top_customers = get_top_customers
gross_margin_pct = get_gross_margin_pct


# ----------------------------------------------------------------------
# Pipeline
# ----------------------------------------------------------------------
def run_pipeline(db_path: str | Path, data_dir: str | Path) -> dict:
    """Run raw -> staging -> dims -> fact ETL.

    Idempotent: raw rows and fact rows already present (by SHA-256
    _row_hash) are skipped, so re-running on the same files loads nothing new.

    Edge cases (never silently dropped -- see ``facts_excluded`` and
    ``facts_excluded_by_reason`` in the returned report):

    - A missing source file raises ``FileNotFoundError`` naming the file;
      a header-only CSV loads 0 rows and the pipeline still succeeds.
    - Malformed amounts/dates coerce to NaN/NaT in staging and are
      excluded from ``fact_sales``, counted in ``facts_excluded``.
    - Orphan order items (order, product, or customer missing) are
      excluded from facts and counted in ``orphan_order_items`` /
      ``facts_excluded_by_reason``.
    - Quantity ``<= 0`` (zero, negative, or unparseable) is excluded:
      returns/negative quantities are NOT loaded as sales facts.
      ``unit_price``/``unit_cost`` must be ``>= 0`` (zero is allowed;
      a zero price yields zero revenue and 0% margin for that line).
    """
    db_path = Path(db_path)
    data_dir = Path(data_dir)
    if not data_dir.exists():
        raise FileNotFoundError(f"Data directory not found: {data_dir}")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    started_at = _now_iso()
    # closing(): sqlite3's own context manager does not close the connection.
    with closing(connect(db_path)) as conn:
        try:
            _create_schema(conn)
            raw_stats = _load_raw(conn, data_dir)
            staging_counts = _rebuild_staging(conn)
            dim_counts = _rebuild_dims(conn)
            fact_stats = _load_facts(conn)

            monthly = get_kpi_by_month(conn)
            category = get_kpi_by_category(conn)
            top = get_top_customers(conn, limit=10)
            margin = get_gross_margin_pct(conn)
            revenue_total = float(conn.execute("SELECT COALESCE(SUM(revenue),0) FROM fact_sales").fetchone()[0])

            cur = conn.execute(
                """INSERT INTO dq_runs
                   (started_at, finished_at, rows_loaded, rows_skipped,
                    facts_inserted, facts_skipped, facts_total, status)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (started_at, _now_iso(), raw_stats["total_loaded"], raw_stats["total_skipped"],
                 fact_stats["facts_inserted"], fact_stats["facts_skipped"], fact_stats["facts_total"], "success"),
            )
            run_id = int(cur.lastrowid)
            conn.commit()

            # Quality checks are part of every run (persisted to dq_checks).
            from warehouse_lite.quality import run_quality_checks  # local import: no cycle at module load

            checks = run_quality_checks(conn)

            report = {
                "status": "success",
                "run_id": run_id,
                "started_at": started_at,
                "db_path": str(db_path),
                "data_dir": str(data_dir),
                "rows_loaded": raw_stats["total_loaded"],
                "rows_skipped": raw_stats["total_skipped"],
                "per_table": {k: raw_stats[k] for k in _RAW_TABLES},
                "staging_counts": staging_counts,
                "dim_counts": dim_counts,
                "facts_inserted": fact_stats["facts_inserted"],
                "facts_skipped": fact_stats["facts_skipped"],
                "facts_total": fact_stats["facts_total"],
                "facts_candidate_rows": fact_stats["facts_candidate_rows"],
                "facts_excluded": fact_stats["facts_excluded"],
                "orphan_order_items": fact_stats["orphan_order_items"],
                "facts_excluded_by_reason": fact_stats["facts_excluded_by_reason"],
                "revenue_total": round(revenue_total, 2),
                "gross_margin_pct": margin,
                "kpi_by_month": monthly.to_dict(orient="records"),
                "kpi_by_category": category.to_dict(orient="records"),
                "top_customers": top.to_dict(orient="records"),
                "dq_checks_passed": sum(1 for c in checks if c["status"] == "PASS"),
                "dq_checks_failed": sum(1 for c in checks if c["status"] == "FAIL"),
            }
            return report
        except Exception:
            try:
                conn.execute(
                    """INSERT INTO dq_runs
                       (started_at, finished_at, rows_loaded, rows_skipped,
                        facts_inserted, facts_skipped, facts_total, status)
                       VALUES (?,?,?,?,?,?,?,?)""",
                    (started_at, _now_iso(), 0, 0, 0, 0, 0, "failed"),
                )
                conn.commit()
            except Exception as secondary_exc:
                # Best-effort failure logging only; the original exception
                # is re-raised below, but do not swallow this one silently.
                print(
                    f"warning: could not log failed run to dq_runs: {secondary_exc}",
                    file=sys.stderr,
                )
            raise


# ----------------------------------------------------------------------
# Deterministic dirty sample data (all dates in 2026)
# ----------------------------------------------------------------------
def write_sample_data(data_dir: str | Path) -> dict:
    """Write dirty 2026 sample CSVs; returns {filename: row_count}."""
    data_dir = Path(data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)

    customers = pd.DataFrame([
        ["C001", "  Ana Torres ", "ANA@EXAMPLE.COM", "Bogota", "Colombia", "Retail"],
        ["C002", "Bruno Diaz", "bruno@example.com", "Medellin", "Colombia", "Wholesale"],
        ["C003", "Carmen Ruiz", "carmen.ruiz@example.com", "Cali", "Colombia", "Retail"],
        ["C004", "Diego Marin", "diego-marin-at-example.com", "Bogota", "Colombia", "Retail"],  # bad email
        ["C005", "Elena Soto", "elena@example.com", "Cartagena", "Colombia", "Premium"],
        ["C006", "Fabio Leon", "fabio@example", "Bogota", "Colombia", "Retail"],  # bad email
        ["C007", "Gloria Paz", "gloria@example.com", "Barranquilla", "Colombia", "Wholesale"],
        ["C008", "Hugo Vidal", "hugo@example.com", "Pereira", "Colombia", "Retail"],
        ["C001", "  Ana Torres ", "ANA@EXAMPLE.COM", "Bogota", "Colombia", "Retail"],  # exact duplicate
        ["C002", "Bruno Diaz ", " bruno@example.com", "Medellin", "Colombia", "Wholesale"],  # whitespace duplicate
    ], columns=EXPECTED_COLUMNS["customers"])

    products = pd.DataFrame([
        ["P001", "Laptop Pro 14", "Electronics", "Computers", "850.00"],
        ["P002", "Wireless Mouse", "Electronics", "Accessories", "$25.50"],
        ["P003", "Office Chair", "Furniture", "Chairs", "120"],
        ["P004", "Standing Desk", "Furniture", "Desks", "300.00"],
        ["P005", "Coffee Beans 1kg", "Grocery", "Coffee", "12.75"],
        ["P006", "Notebook A5", "Stationery", "Paper", "4.20"],
        ["P007", "Monitor 27in", "Electronics", "Monitors", "210.00"],
        ["P008", "Desk Lamp", "Furniture", "Lighting", "abc"],  # bad cost
        ["P001", "Laptop Pro 14", "Electronics", "Computers", "850.00"],  # duplicate
    ], columns=EXPECTED_COLUMNS["products"])

    orders = pd.DataFrame([
        ["O1001", "C001", "2026-01-10", "completed"],
        ["O1002", "C002", "2026-01-18", "completed"],
        ["O1003", "C003", "01/25/2026", "completed"],
        ["O1004", "C001", "2026-02-03", "completed"],
        ["O1005", "C005", "Feb 12, 2026", "completed"],
        ["O1006", "C002", "2026-02-20", "completed"],
        ["O1007", "C007", "2026-03-05", "completed"],
        ["O1008", "C004", "2026-03-11", "completed"],
        ["O1009", "C008", "2026-03-19", "completed"],
        ["O1010", "C006", "2026-04-02", "completed"],
        ["O1011", "C001", "2026-04-15", "completed"],
        ["O1012", "C003", "2026-05-01", "completed"],
        ["O1013", "C005", "2026-05-09", "completed"],
        ["O1014", "C007", "2026-06-06", "completed"],
        ["O1015", "C002", "2026-99-99", "completed"],  # bad date
        ["O1016", "C001", "not-a-date", "completed"],  # bad date
        ["O1001", "C001", "2026-01-10", "completed"],  # duplicate order
        ["O1017", "C008", "2026-06-18", "pending"],
    ], columns=EXPECTED_COLUMNS["orders"])

    items_raw = [
        ["O1001", "I001", "P001", "1", "1200.00"],
        ["O1001", "I002", "P002", "2", "49.99"],
        ["O1002", "I003", "P007", "2", "349.99"],
        ["O1002", "I004", "P002", "1", "$49.99"],
        ["O1003", "I005", "P003", "1", "189.00"],
        ["O1004", "I006", "P005", "3", "19.99"],
        ["O1004", "I007", "P006", "10", "6.50"],
        ["O1005", "I008", "P001", "1", "1200.00"],
        ["O1005", "I009", "P007", "1", "349.99"],
        ["O1006", "I010", "P004", "2", "449.00"],
        ["O1007", "I011", "P003", "4", "189.00"],
        ["O1008", "I012", "P002", "5", "49.99"],
        ["O1009", "I013", "P005", "2", "19.99"],
        ["O1010", "I014", "P006", "20", "6.50"],
        ["O1011", "I015", "P001", "2", "1200.00"],
        ["O1011", "I016", "P002", "2", "49.99"],
        ["O1012", "I017", "P004", "1", "449.00"],
        ["O1013", "I018", "P007", "1", "349.99"],
        ["O1014", "I019", "P003", "2", "189.00"],
        ["O1015", "I020", "P001", "1", "1200.00"],   # bad-date order -> excluded from fact
        ["O1016", "I021", "P002", "1", "49.99"],    # bad-date order -> excluded from fact
        ["O1017", "I022", "P008", "1", "59.99"],    # bad product cost -> excluded from fact
        ["O1001", "I001", "P001", "1", "1200.00"],  # duplicate item
        ["O1003", "I023", "P006", "abc", "6.50"],   # bad quantity -> excluded from fact
        ["O1004", "I024", "P002", "1", "N/A"],      # bad amount -> excluded from fact
        ["O1017", "I025", "P002", "-1", "49.99"],   # negative quantity -> excluded from fact
    ]
    items = pd.DataFrame(items_raw, columns=EXPECTED_COLUMNS["order_items"])

    counts = {}
    for name, frame in (("customers", customers), ("products", products), ("orders", orders), ("order_items", items)):
        frame.to_csv(data_dir / f"{name}.csv", index=False)
        counts[f"{name}.csv"] = int(len(frame))
    return counts
