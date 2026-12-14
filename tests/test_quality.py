"""Data quality tests: structure, persistence, and failure detection."""
import sqlite3

from warehouse_lite.etl import connect, run_pipeline
from warehouse_lite.quality import run_quality_checks

REQUIRED_CHECKS = {
    "dim_customer_null_pk", "dim_product_null_pk", "fact_null_pk",
    "orphan_fact_customer", "orphan_fact_product", "orphan_fact_date",
    "negative_revenue", "invalid_staging_dates", "invalid_customer_emails",
    "duplicate_fact_hash", "null_revenue",
}


def _by_name(checks):
    return {c["check_name"]: c for c in checks}


def _insert_fact(conn, **overrides):
    row = {
        "order_id": "OX", "order_item_id": "IX", "customer_id": "C001",
        "product_id": "P001", "date_key": 20260115, "order_date": "2026-01-15",
        "quantity": 1, "unit_price": 100.0, "unit_cost": 60.0,
        "revenue": 100.0, "cost": 60.0, "gross_profit": 40.0,
        "margin_pct": 40.0, "_row_hash": "bad-hash-1",
    }
    row.update(overrides)
    cols = ", ".join(row)
    conn.execute(f"INSERT INTO fact_sales ({cols}) VALUES ({','.join('?' * len(row))})", tuple(row.values()))
    conn.commit()


def test_quality_checks_structure_and_persistence(tmp_path, clean_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, clean_data)
    conn = connect(db)
    try:
        checks = run_quality_checks(conn)
        names = {c["check_name"] for c in checks}
        assert REQUIRED_CHECKS <= names
        for check in checks:
            assert set(check) >= {"check_name", "status", "failed_rows", "total_rows", "details", "checked_at"}
            assert check["status"] in {"PASS", "FAIL"}
        persisted = conn.execute("SELECT COUNT(*) FROM dq_checks").fetchone()[0]
        # Pipeline already ran the checks once; this run must add one row per check.
        assert persisted >= len(checks)
    finally:
        conn.close()


def test_quality_passes_on_clean_data(tmp_path, clean_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, clean_data)
    conn = connect(db)
    try:
        checks = _by_name(run_quality_checks(conn))
        for name in REQUIRED_CHECKS:
            assert checks[name]["status"] == "PASS", f"{name} should pass on clean data"
            assert checks[name]["failed_rows"] == 0
    finally:
        conn.close()


def test_quality_detects_bad_dates_and_emails(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, dirty_data)
    conn = connect(db)
    try:
        checks = _by_name(run_quality_checks(conn))
        assert checks["invalid_staging_dates"]["status"] == "FAIL"
        assert checks["invalid_staging_dates"]["failed_rows"] >= 1
        assert checks["invalid_customer_emails"]["status"] == "FAIL"
        assert checks["invalid_customer_emails"]["failed_rows"] >= 1
    finally:
        conn.close()


def test_quality_detects_negative_revenue(tmp_path, clean_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, clean_data)
    conn = connect(db)
    try:
        _insert_fact(conn, revenue=-50.0, gross_profit=-110.0, _row_hash="neg-rev-hash")
        checks = _by_name(run_quality_checks(conn))
        assert checks["negative_revenue"]["status"] == "FAIL"
        assert checks["negative_revenue"]["failed_rows"] == 1
    finally:
        conn.close()


def test_quality_detects_orphan_fact_fks(tmp_path, clean_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, clean_data)
    conn = connect(db)
    try:
        _insert_fact(conn, customer_id="C999", product_id="P999", date_key=20991231,
                     _row_hash="orphan-hash")
        checks = _by_name(run_quality_checks(conn))
        assert checks["orphan_fact_customer"]["failed_rows"] >= 1
        assert checks["orphan_fact_product"]["failed_rows"] >= 1
        assert checks["orphan_fact_date"]["failed_rows"] >= 1
    finally:
        conn.close()


def test_quality_on_empty_database_reports_fail_not_crash(tmp_path):
    db = tmp_path / "empty.db"
    sqlite3.connect(str(db)).close()
    conn = connect(db)
    try:
        checks = run_quality_checks(conn)
        assert checks and all(c["status"] == "FAIL" for c in checks)
    finally:
        conn.close()
