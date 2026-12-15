"""Audit edge-case tests (2026 QA/security hardening).

Covers: missing input files (clear FileNotFoundError naming the file),
header-only / zero-byte CSVs, malformed amounts/dates quarantined and
counted instead of crashing, 3x rerun idempotency, orphan order items,
negative/zero quantity handling, the quality module's former silent
``except: return 0`` (false PASS), and SQLite connection closing.
"""
from contextlib import closing
from pathlib import Path

import pandas as pd
import pytest

from warehouse_lite.cli import build_report, main
from warehouse_lite.etl import EXPECTED_COLUMNS, connect, run_pipeline
from warehouse_lite.quality import run_quality_checks

_DEFAULTS = {
    "customers": [["C001", "Ana Torres", "ana@example.com", "Bogota", "Colombia", "Retail"]],
    "products": [
        ["P001", "Laptop Pro", "Electronics", "Computers", "800.00"],
        ["P002", "Mouse", "Electronics", "Accessories", "25.50"],
    ],
    "orders": [["O001", "C001", "2026-01-15", "completed"]],
    "order_items": [["O001", "I001", "P001", "2", "1200.00"]],
}


def make_data(data_dir, **overrides):
    data_dir = Path(data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)
    for source, columns in EXPECTED_COLUMNS.items():
        rows = overrides.get(source, _DEFAULTS[source])
        pd.DataFrame(rows, columns=columns).to_csv(data_dir / f"{source}.csv", index=False)
    return data_dir


def _fact_item_ids(db):
    with closing(connect(db)) as conn:
        rows = conn.execute("SELECT order_item_id FROM fact_sales ORDER BY order_item_id").fetchall()
    return [r[0] for r in rows]


def _scalar(db, sql):
    with closing(connect(db)) as conn:
        return conn.execute(sql).fetchone()[0]


# ----------------------------------------------------------------------
# Missing / empty input files
# ----------------------------------------------------------------------
@pytest.mark.parametrize("source", ["customers", "products", "orders", "order_items"])
def test_missing_input_file_raises_naming_file(tmp_path, source):
    data_dir = make_data(tmp_path / "data")
    (data_dir / f"{source}.csv").unlink()
    with pytest.raises(FileNotFoundError, match=rf"{source}\.csv"):
        run_pipeline(tmp_path / "wh.db", data_dir)


def test_cli_missing_input_file_exit2_names_file(tmp_path, capsys):
    data_dir = make_data(tmp_path / "data")
    (data_dir / "products.csv").unlink()
    assert main(["run", "--data", str(data_dir), "--db", str(tmp_path / "wh.db")]) == 2
    assert "products.csv" in capsys.readouterr().err


def test_header_only_csvs_load_zero_rows_and_succeed(tmp_path):
    data_dir = tmp_path / "data"
    make_data(
        data_dir,
        customers=[], products=[], orders=[], order_items=[],
    )
    report = run_pipeline(tmp_path / "wh.db", data_dir)
    assert report["status"] == "success"
    assert report["rows_loaded"] == 0
    assert report["rows_skipped"] == 0
    assert report["facts_total"] == 0
    assert report["facts_inserted"] == 0
    assert report["facts_excluded"] == 0
    assert report["orphan_order_items"] == 0
    assert report["revenue_total"] == 0
    assert report["staging_counts"] == {
        "stg_customers": 0, "stg_products": 0, "stg_orders": 0, "stg_order_items": 0,
    }
    assert report["kpi_by_month"] == []


def test_header_only_order_items_loads_zero_facts(tmp_path):
    data_dir = make_data(tmp_path / "data", order_items=[])
    report = run_pipeline(tmp_path / "wh.db", data_dir)
    assert report["rows_loaded"] > 0
    assert report["facts_total"] == 0
    assert report["facts_excluded"] == 0


def test_empty_pipeline_report_still_builds(tmp_path):
    data_dir = make_data(tmp_path / "data", customers=[], products=[], orders=[], order_items=[])
    db = tmp_path / "wh.db"
    run_pipeline(db, data_dir)
    xlsx = build_report(db, tmp_path / "report.xlsx")
    assert xlsx.exists() and xlsx.stat().st_size > 0


def test_zero_byte_csv_raises_value_error_naming_file(tmp_path):
    data_dir = make_data(tmp_path / "data")
    (data_dir / "orders.csv").write_bytes(b"")
    with pytest.raises(ValueError, match=r"orders\.csv.*empty"):
        run_pipeline(tmp_path / "wh.db", data_dir)


# ----------------------------------------------------------------------
# Malformed amounts/dates: quarantined and counted, never a crash
# ----------------------------------------------------------------------
def test_malformed_amounts_and_dates_quarantined_counted_not_crashing(tmp_path):
    orders = [
        ["O001", "C001", "2026-01-15", "completed"],
        ["O002", "C001", "2026-99-99", "completed"],   # invalid date
        ["O003", "C001", "not-a-date", "completed"],   # invalid date
        ["O004", "C001", "", "completed"],             # empty date
        ["O005", "C001", "2026-02-30", "completed"],   # impossible date
    ]
    items = [
        ["O001", "I001", "P001", "abc", "1200.00"],    # bad quantity
        ["O001", "I002", "P001", "1", "N/A"],          # bad amount
        ["O001", "I003", "P001", "1", "$bad"],         # bad amount
        ["O001", "I004", "P001", "", "1200.00"],       # empty quantity
        ["O001", "I005", "P001", "1", ""],             # empty amount
        ["O002", "I006", "P001", "1", "1200.00"],      # bad-date order
        ["O003", "I007", "P001", "1", "1200.00"],      # bad-date order
        ["O004", "I008", "P001", "1", "1200.00"],      # bad-date order
        ["O005", "I009", "P001", "1", "1200.00"],      # bad-date order
        ["O001", "I010", "P001", "1", "1200.00"],      # only valid line
    ]
    data_dir = make_data(tmp_path / "data", orders=orders, order_items=items)
    db = tmp_path / "wh.db"
    report = run_pipeline(db, data_dir)  # must not raise
    assert report["facts_total"] == 1
    assert report["revenue_total"] == pytest.approx(1200.0)
    assert report["facts_excluded"] == 9
    by_reason = report["facts_excluded_by_reason"]
    assert by_reason["invalid_date"] == 4
    assert by_reason["invalid_quantity"] == 2
    assert by_reason["invalid_unit_price"] == 3
    assert _fact_item_ids(db) == ["I010"]


# ----------------------------------------------------------------------
# Idempotency across 3 runs
# ----------------------------------------------------------------------
def test_rerun_pipeline_three_times_facts_unchanged(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    first = run_pipeline(db, dirty_data)
    second = run_pipeline(db, dirty_data)
    third = run_pipeline(db, dirty_data)
    assert first["facts_total"] == second["facts_total"] == third["facts_total"] == 4
    for rerun in (second, third):
        assert rerun["rows_loaded"] == 0
        assert rerun["facts_inserted"] == 0
        assert rerun["facts_skipped"] == 4
        assert rerun["revenue_total"] == pytest.approx(first["revenue_total"])
    assert _scalar(db, "SELECT COUNT(*) FROM fact_sales") == 4
    assert _scalar(db, "SELECT COUNT(*) FROM dq_runs") == 3


# ----------------------------------------------------------------------
# Orphan order items: excluded from facts, counted and reported
# ----------------------------------------------------------------------
def test_orphan_order_items_excluded_and_counted(tmp_path):
    orders = [
        ["O001", "C001", "2026-01-15", "completed"],
        ["O002", "C999", "2026-01-15", "completed"],  # customer missing
    ]
    items = [
        ["O001", "I001", "P001", "1", "100.00"],      # valid
        ["O999", "I002", "P001", "1", "100.00"],      # missing order
        ["O001", "I003", "P999", "1", "100.00"],      # missing product
        ["O999", "I004", "P999", "1", "100.00"],      # missing order + product
        ["O002", "I005", "P001", "1", "100.00"],      # missing customer (via order)
    ]
    data_dir = make_data(tmp_path / "data", orders=orders, order_items=items)
    db = tmp_path / "wh.db"
    report = run_pipeline(db, data_dir)
    assert report["facts_total"] == 1
    assert report["facts_excluded"] == 4
    assert report["orphan_order_items"] == 4
    by_reason = report["facts_excluded_by_reason"]
    assert by_reason["missing_order"] == 2
    assert by_reason["missing_product"] == 2
    assert by_reason["missing_customer"] == 1
    assert by_reason["orphan_order_items"] == 4
    assert _fact_item_ids(db) == ["I001"]
    # Staging retains the orphans (auditable); DQ checks surface them.
    assert _scalar(db, "SELECT COUNT(*) FROM stg_order_items") == 5
    with closing(connect(db)) as conn:
        checks = {c["check_name"]: c for c in run_quality_checks(conn)}
    assert checks["orphan_order_item_order"]["status"] == "FAIL"
    assert checks["orphan_order_item_order"]["failed_rows"] == 2
    assert checks["orphan_order_item_product"]["failed_rows"] == 2
    assert checks["orphan_order_customer"]["failed_rows"] == 1


# ----------------------------------------------------------------------
# Negative / zero quantity (and amount) handling
# ----------------------------------------------------------------------
def test_negative_and_zero_quantity_excluded_and_counted(tmp_path):
    """Quantity <= 0 is excluded from facts (returns are not sales).

    Zero unit_price is allowed (zero revenue); negative price/cost excluded.
    """
    products = [
        ["P001", "Laptop Pro", "Electronics", "Computers", "800.00"],
        ["P002", "Mouse", "Electronics", "Accessories", "25.50"],
        ["P003", "Negative Cost", "Electronics", "Misc", "-5"],
        ["P004", "Bad Cost", "Electronics", "Misc", "abc"],
    ]
    items = [
        ["O001", "I001", "P001", "2", "100.00"],      # valid
        ["O001", "I002", "P001", "0", "100.00"],      # zero quantity -> excluded
        ["O001", "I003", "P001", "-1", "100.00"],     # negative quantity -> excluded
        ["O001", "I004", "P001", "-5", "100.00"],     # negative quantity -> excluded
        ["O001", "I005", "P001", "1", "0"],           # zero price -> allowed, revenue 0
        ["O001", "I006", "P001", "1", "-10.00"],      # negative price -> excluded
        ["O001", "I007", "P002", "1", "50.00"],       # valid
        ["O001", "I008", "P003", "1", "100.00"],      # negative cost -> excluded
        ["O001", "I009", "P004", "1", "100.00"],      # unparseable cost -> excluded
    ]
    data_dir = make_data(tmp_path / "data", products=products, order_items=items)
    db = tmp_path / "wh.db"
    report = run_pipeline(db, data_dir)
    assert report["facts_total"] == 3
    assert report["facts_excluded"] == 6
    assert report["revenue_total"] == pytest.approx(250.0)
    by_reason = report["facts_excluded_by_reason"]
    assert by_reason["invalid_quantity"] == 3
    assert by_reason["invalid_unit_price"] == 1
    assert by_reason["invalid_unit_cost"] == 2
    assert _fact_item_ids(db) == ["I001", "I005", "I007"]
    with closing(connect(db)) as conn:
        checks = {c["check_name"]: c for c in run_quality_checks(conn)}
    assert checks["nonpositive_quantity_staging"]["status"] == "FAIL"
    assert checks["nonpositive_quantity_staging"]["failed_rows"] == 3


# ----------------------------------------------------------------------
# Silent-except regression + connection lifecycle + documentation
# ----------------------------------------------------------------------
def test_quality_sql_error_is_fail_not_silent_pass(tmp_path):
    """A check whose SQL cannot run (bad column) must FAIL, never PASS 0."""
    db = tmp_path / "broken.db"
    with closing(connect(db)) as conn:
        conn.execute("CREATE TABLE dim_customer (wrong_column TEXT)")
        conn.execute("CREATE TABLE dim_product (product_id TEXT)")
        conn.execute("CREATE TABLE fact_sales (order_id TEXT)")
        conn.execute("CREATE TABLE dim_date (date_key INTEGER)")
        conn.execute("CREATE TABLE stg_orders (order_date TEXT)")
        conn.execute("CREATE TABLE stg_customers (is_valid_email INTEGER)")
        conn.commit()
        checks = {c["check_name"]: c for c in run_quality_checks(conn)}
    broken = checks["dim_customer_null_pk"]
    assert broken["status"] == "FAIL"
    assert broken["failed_rows"] == 1
    assert "check failed to run" in broken["details"]


def test_run_pipeline_and_report_close_sqlite_connections(tmp_path, dirty_data):
    """After run/report return, the DB file must be deletable (no leaked lock)."""
    db = tmp_path / "wh.db"
    run_pipeline(db, dirty_data)
    build_report(db, tmp_path / "report.xlsx")
    db.unlink()  # would raise PermissionError on Windows if a connection leaked


def test_readme_documents_edge_case_handling():
    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")
    assert "## Edge-case handling" in readme
    assert "Negative/zero quantity" in readme
    assert "Orphan order items" in readme
    assert "Header-only" in readme or "header only" in readme.lower()
