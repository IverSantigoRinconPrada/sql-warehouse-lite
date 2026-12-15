"""ETL tests: cleaning helpers, layered pipeline, idempotency, KPIs."""
import sqlite3

import pandas as pd
import pytest

from warehouse_lite.etl import (
    clean_date_series,
    clean_numeric_series,
    compute_row_hash,
    get_gross_margin_pct,
    get_kpi_by_category,
    get_kpi_by_month,
    get_top_customers,
    is_valid_email,
    run_pipeline,
    write_sample_data,
)


def _tables(db_path):
    conn = sqlite3.connect(str(db_path))
    try:
        return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    finally:
        conn.close()


def _scalar(db_path, sql):
    conn = sqlite3.connect(str(db_path))
    try:
        return conn.execute(sql).fetchone()[0]
    finally:
        conn.close()


def test_row_hash_is_deterministic_and_sensitive():
    assert compute_row_hash(["a", "1"]) == compute_row_hash(["a", "1"])
    assert compute_row_hash(["a", "1"]) != compute_row_hash(["a", "2"])
    assert len(compute_row_hash(["a"])) == 64


def test_clean_numeric_currency_and_bad_values():
    result = clean_numeric_series(pd.Series(["$1,200.50", " 42 ", "N/A", "abc", ""]))
    assert result.iloc[0] == 1200.50
    assert result.iloc[1] == 42
    assert pd.isna(result.iloc[2]) and pd.isna(result.iloc[3]) and pd.isna(result.iloc[4])


def test_clean_dates_mixed_formats_and_invalid():
    result = clean_date_series(pd.Series(["2026-01-15", "03/05/2026", "2026-99-99", "not-a-date", ""]))
    assert result.iloc[0].strftime("%Y-%m-%d") == "2026-01-15"
    assert result.iloc[1].strftime("%Y-%m-%d") == "2026-03-05"
    assert pd.isna(result.iloc[2]) and pd.isna(result.iloc[3]) and pd.isna(result.iloc[4])


def test_is_valid_email():
    assert is_valid_email("ana@example.com")
    assert is_valid_email(" ANA@EXAMPLE.COM ")
    assert not is_valid_email("carlos-at-example.com")
    assert not is_valid_email("fabio@example")
    assert not is_valid_email("")
    assert not is_valid_email(None)


def test_pipeline_creates_all_layers(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, dirty_data)
    tables = _tables(db)
    for expected in (
        "raw_orders", "raw_order_items", "raw_products", "raw_customers",
        "stg_orders", "stg_order_items", "stg_products", "stg_customers",
        "dim_customer", "dim_product", "dim_date", "fact_sales", "dq_runs", "dq_checks",
    ):
        assert expected in tables


def test_pipeline_report_shape_and_counts(tmp_path, dirty_data):
    report = run_pipeline(tmp_path / "wh.db", dirty_data)
    assert report["status"] == "success"
    assert report["rows_loaded"] > 0
    # 3 exact duplicate rows inside the source files are skipped on first load.
    assert report["rows_skipped"] == 3
    assert report["facts_total"] == 4
    assert report["facts_inserted"] == 4
    assert report["revenue_total"] == pytest.approx(3750.0)
    assert report["run_id"] >= 1


def test_staging_trims_and_iso_dates(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, dirty_data)
    assert _scalar(db, "SELECT order_date FROM stg_orders WHERE order_id='O003'") == "2026-03-05"
    # Whitespace-trimmed, lower-cased duplicate customer collapsed to one row.
    assert _scalar(db, "SELECT COUNT(*) FROM stg_customers WHERE customer_id='C001'") == 1
    assert _scalar(db, "SELECT email FROM stg_customers WHERE customer_id='C001'") == "ana@example.com"
    assert _scalar(db, "SELECT COUNT(*) FROM stg_products WHERE product_id='P001'") == 1


def test_staging_numeric_amounts(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, dirty_data)
    assert _scalar(db, "SELECT unit_cost FROM stg_products WHERE product_id='P002'") == pytest.approx(25.50)
    assert _scalar(db, "SELECT quantity FROM stg_order_items WHERE order_item_id='I001'") == 2


def test_dims_populated(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, dirty_data)
    assert _scalar(db, "SELECT COUNT(*) FROM dim_customer") >= 2
    assert _scalar(db, "SELECT COUNT(*) FROM dim_product") == 2
    # 2026-03-05 from US format and 2026-01-15 / 2026-02-10 -> integer date keys.
    # closing(): a bare sqlite3.connect(...).execute(...) would leak the connection.
    from contextlib import closing

    with closing(sqlite3.connect(str(db))) as conn:
        keys = {r[0] for r in conn.execute("SELECT date_key FROM dim_date")}
    assert 20260115 in keys and 20260305 in keys


def test_fact_revenue_cost_margin_math(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, dirty_data)
    conn = sqlite3.connect(str(db))
    rev, cost, gp, margin = conn.execute(
        "SELECT revenue, cost, gross_profit, margin_pct FROM fact_sales WHERE order_item_id='I001'"
    ).fetchone()
    conn.close()
    assert rev == pytest.approx(2400.0)   # 2 x 1200
    assert cost == pytest.approx(1600.0)  # 2 x 800
    assert gp == pytest.approx(800.0)
    assert margin == pytest.approx(800.0 / 2400.0 * 100, abs=0.01)


def test_fact_excludes_bad_date_and_bad_amounts(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    report = run_pipeline(db, dirty_data)
    assert report["facts_excluded"] >= 3  # bad qty, bad price, bad-date order items
    assert _scalar(db, "SELECT COUNT(*) FROM fact_sales WHERE order_id='O004'") == 0
    assert _scalar(db, "SELECT COUNT(*) FROM fact_sales WHERE order_item_id IN ('I005','I006')") == 0


def test_pipeline_idempotent_second_run(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    first = run_pipeline(db, dirty_data)
    second = run_pipeline(db, dirty_data)
    assert second["rows_loaded"] == 0
    # Every source row (incl. the 3 within-file duplicates) is skipped on re-run.
    assert second["rows_skipped"] == first["rows_loaded"] + first["rows_skipped"]
    assert second["facts_inserted"] == 0
    assert second["facts_skipped"] == first["facts_total"]
    assert second["facts_total"] == first["facts_total"] == 4
    assert _scalar(db, "SELECT COUNT(*) FROM dq_runs") == 2


def test_pipeline_incremental_new_rows_only(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    first = run_pipeline(db, dirty_data)
    orders = pd.read_csv(dirty_data / "orders.csv", dtype=str, keep_default_na=False)
    orders = pd.concat([orders, pd.DataFrame([["O005", "C002", "2026-04-01", "completed"]],
                                              columns=orders.columns)], ignore_index=True)
    orders.to_csv(dirty_data / "orders.csv", index=False)
    items = pd.read_csv(dirty_data / "order_items.csv", dtype=str, keep_default_na=False)
    items = pd.concat([items, pd.DataFrame([["O005", "I008", "P002", "3", "50.00"]],
                                            columns=items.columns)], ignore_index=True)
    items.to_csv(dirty_data / "order_items.csv", index=False)
    second = run_pipeline(db, dirty_data)
    assert second["rows_loaded"] == 2
    assert second["facts_inserted"] == 1
    assert second["facts_total"] == first["facts_total"] + 1


def test_kpi_by_month(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, dirty_data)
    conn = sqlite3.connect(str(db))
    monthly = get_kpi_by_month(conn)
    conn.close()
    jan = monthly[monthly["month_key"] == "2026-01"].iloc[0]
    assert jan["revenue"] == pytest.approx(2450.0)
    assert jan["orders"] == 1
    assert set(monthly["month_key"]) == {"2026-01", "2026-02", "2026-03"}


def test_kpi_by_category_and_top_customers(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, dirty_data)
    conn = sqlite3.connect(str(db))
    by_cat = get_kpi_by_category(conn)
    top = get_top_customers(conn, limit=2)
    conn.close()
    computers = by_cat[by_cat["sub_category"] == "Computers"].iloc[0]
    assert computers["revenue"] == pytest.approx(3600.0)
    assert top.iloc[0]["customer_id"] == "C001"
    assert top.iloc[0]["revenue"] == pytest.approx(3650.0)


def test_gross_margin_pct(tmp_path, dirty_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, dirty_data)
    conn = sqlite3.connect(str(db))
    margin = get_gross_margin_pct(conn)
    conn.close()
    assert margin == pytest.approx(1273.5 / 3750.0 * 100, abs=0.01)


def test_missing_data_dir_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        run_pipeline(tmp_path / "wh.db", tmp_path / "nope")


def test_missing_column_raises(tmp_path, dirty_data):
    orders = pd.read_csv(dirty_data / "orders.csv")
    orders.drop(columns=["status"]).to_csv(dirty_data / "orders.csv", index=False)
    with pytest.raises(ValueError, match="missing columns"):
        run_pipeline(tmp_path / "wh.db", dirty_data)


def test_write_sample_data_dirty_2026(tmp_path):
    counts = write_sample_data(tmp_path / "sample")
    assert set(counts) == {"customers.csv", "products.csv", "orders.csv", "order_items.csv"}
    orders_text = (tmp_path / "sample" / "orders.csv").read_text(encoding="utf-8")
    assert "2026-99-99" in orders_text
    customers = pd.read_csv(tmp_path / "sample" / "customers.csv", dtype=str)
    assert customers.duplicated().any()  # exact duplicate rows present
