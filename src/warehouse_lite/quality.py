"""Data quality checks for the warehouse database.

run_quality_checks(conn) evaluates a fixed set of checks, persists every
result to dq_checks, and returns a list of dicts:
    {check_name, status ("PASS"/"FAIL"), failed_rows, total_rows, details, checked_at}
"""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone

__all__ = ["run_quality_checks", "CHECKS"]

_SCHEMA = """CREATE TABLE IF NOT EXISTS dq_checks (
    check_id INTEGER PRIMARY KEY AUTOINCREMENT, check_name TEXT NOT NULL,
    status TEXT NOT NULL, failed_rows INTEGER NOT NULL, total_rows INTEGER NOT NULL,
    details TEXT, checked_at TEXT)"""


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _table_exists(conn, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    return row is not None


def _count(conn, sql: str) -> int:
    # Let sqlite3.Error propagate: run_quality_checks turns it into a FAIL
    # with the error in details. Returning 0 here would silently PASS a
    # broken check (e.g. a missing column) -- a false green.
    value = conn.execute(sql).fetchone()[0]
    return int(value or 0)


# Each check: (name, failed_sql, total_sql, details)
CHECKS = [
    (
        "dim_customer_null_pk",
        "SELECT COUNT(*) FROM dim_customer WHERE customer_id IS NULL OR TRIM(customer_id) = ''",
        "SELECT COUNT(*) FROM dim_customer",
        "Customers in dim_customer without a customer_id",
    ),
    (
        "dim_product_null_pk",
        "SELECT COUNT(*) FROM dim_product WHERE product_id IS NULL OR TRIM(product_id) = ''",
        "SELECT COUNT(*) FROM dim_product",
        "Products in dim_product without a product_id",
    ),
    (
        "fact_null_pk",
        "SELECT COUNT(*) FROM fact_sales WHERE order_id IS NULL OR TRIM(order_id) = ''"
        " OR customer_id IS NULL OR product_id IS NULL OR order_date IS NULL",
        "SELECT COUNT(*) FROM fact_sales",
        "Fact rows with a null/empty key or order_date",
    ),
    (
        "orphan_fact_customer",
        "SELECT COUNT(*) FROM fact_sales f LEFT JOIN dim_customer c"
        " ON c.customer_id = f.customer_id WHERE c.customer_id IS NULL",
        "SELECT COUNT(*) FROM fact_sales",
        "fact_sales rows whose customer_id is missing from dim_customer",
    ),
    (
        "orphan_fact_product",
        "SELECT COUNT(*) FROM fact_sales f LEFT JOIN dim_product p"
        " ON p.product_id = f.product_id WHERE p.product_id IS NULL",
        "SELECT COUNT(*) FROM fact_sales",
        "fact_sales rows whose product_id is missing from dim_product",
    ),
    (
        "orphan_fact_date",
        "SELECT COUNT(*) FROM fact_sales f LEFT JOIN dim_date d"
        " ON d.date_key = f.date_key WHERE d.date_key IS NULL",
        "SELECT COUNT(*) FROM fact_sales",
        "fact_sales rows whose date_key is missing from dim_date",
    ),
    (
        "negative_revenue",
        "SELECT COUNT(*) FROM fact_sales WHERE revenue < 0",
        "SELECT COUNT(*) FROM fact_sales",
        "fact_sales rows with revenue < 0",
    ),
    (
        "negative_quantity",
        "SELECT COUNT(*) FROM fact_sales WHERE quantity < 0",
        "SELECT COUNT(*) FROM fact_sales",
        "fact_sales rows with quantity < 0",
    ),
    (
        "null_revenue",
        "SELECT COUNT(*) FROM fact_sales WHERE revenue IS NULL",
        "SELECT COUNT(*) FROM fact_sales",
        "fact_sales rows with null revenue",
    ),
    (
        "duplicate_fact_hash",
        "SELECT COALESCE(SUM(cnt - 1), 0) FROM (SELECT COUNT(*) AS cnt FROM fact_sales"
        " GROUP BY _row_hash HAVING COUNT(*) > 1)",
        "SELECT COUNT(*) FROM fact_sales",
        "Duplicate fact_sales _row_hash values beyond the first occurrence",
    ),
    (
        "invalid_staging_dates",
        "SELECT COUNT(*) FROM stg_orders WHERE order_date IS NULL",
        "SELECT COUNT(*) FROM stg_orders",
        "Orders in stg_orders whose order_date could not be parsed to ISO YYYY-MM-DD",
    ),
    (
        "invalid_customer_emails",
        "SELECT COUNT(*) FROM stg_customers WHERE is_valid_email = 0",
        "SELECT COUNT(*) FROM stg_customers",
        "Customers in stg_customers with an invalid email address",
    ),
    (
        "orphan_order_item_order",
        "SELECT COUNT(*) FROM stg_order_items oi LEFT JOIN stg_orders o"
        " ON o.order_id = oi.order_id WHERE o.order_id IS NULL",
        "SELECT COUNT(*) FROM stg_order_items",
        "Staging order items whose order_id is missing from stg_orders"
        " (excluded from fact_sales)",
    ),
    (
        "orphan_order_item_product",
        "SELECT COUNT(*) FROM stg_order_items oi LEFT JOIN stg_products p"
        " ON p.product_id = oi.product_id WHERE p.product_id IS NULL",
        "SELECT COUNT(*) FROM stg_order_items",
        "Staging order items whose product_id is missing from stg_products"
        " (excluded from fact_sales)",
    ),
    (
        "orphan_order_customer",
        "SELECT COUNT(*) FROM stg_orders o LEFT JOIN stg_customers c"
        " ON c.customer_id = o.customer_id WHERE c.customer_id IS NULL",
        "SELECT COUNT(*) FROM stg_orders",
        "Staging orders whose customer_id is missing from stg_customers"
        " (their order items are excluded from fact_sales)",
    ),
    (
        "nonpositive_quantity_staging",
        "SELECT COUNT(*) FROM stg_order_items WHERE quantity IS NULL OR quantity <= 0",
        "SELECT COUNT(*) FROM stg_order_items",
        "Staging order items with null, zero, or negative quantity"
        " (excluded from fact_sales; returns are not loaded as sales)",
    ),
]


_REQUIRED = {
    "dim_customer_null_pk": ("dim_customer",),
    "dim_product_null_pk": ("dim_product",),
    "fact_null_pk": ("fact_sales",),
    "orphan_fact_customer": ("fact_sales", "dim_customer"),
    "orphan_fact_product": ("fact_sales", "dim_product"),
    "orphan_fact_date": ("fact_sales", "dim_date"),
    "negative_revenue": ("fact_sales",),
    "negative_quantity": ("fact_sales",),
    "null_revenue": ("fact_sales",),
    "duplicate_fact_hash": ("fact_sales",),
    "invalid_staging_dates": ("stg_orders",),
    "invalid_customer_emails": ("stg_customers",),
    "orphan_order_item_order": ("stg_order_items", "stg_orders"),
    "orphan_order_item_product": ("stg_order_items", "stg_products"),
    "orphan_order_customer": ("stg_orders", "stg_customers"),
    "nonpositive_quantity_staging": ("stg_order_items",),
}


def run_quality_checks(conn) -> list[dict]:
    """Run all quality checks against an open sqlite3 connection.

    Results are persisted to dq_checks and also returned as a list of dicts.
    Missing tables -- and any other SQL error in a check -- are reported as
    FAIL (never raised, never silently PASSed with a count of 0).
    The caller owns ``conn`` and must close it (see ``etl.connect``).
    """
    conn.execute(_SCHEMA)
    checked_at = _now_iso()
    results: list[dict] = []
    for name, failed_sql, total_sql, details in CHECKS:
        required = _REQUIRED.get(name, ())
        missing = [t for t in required if not _table_exists(conn, t)]
        if missing:
            failed, total = 1, 0
            detail_text = f"{details}; missing table(s): {', '.join(missing)}"
        else:
            try:
                failed = _count(conn, failed_sql)
                total = _count(conn, total_sql)
                detail_text = details
            except sqlite3.Error as exc:
                failed, total = 1, 0
                detail_text = f"{details}; check failed to run: {exc}"
        result = {
            "check_name": name,
            "status": "PASS" if failed == 0 else "FAIL",
            "failed_rows": failed,
            "total_rows": total,
            "details": detail_text,
            "checked_at": checked_at,
        }
        results.append(result)
        conn.execute(
            "INSERT INTO dq_checks (check_name, status, failed_rows, total_rows, details, checked_at)"
            " VALUES (?,?,?,?,?,?)",
            (name, result["status"], failed, total, detail_text, checked_at),
        )
    conn.commit()
    return results
