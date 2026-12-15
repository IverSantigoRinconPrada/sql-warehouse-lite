"""Command line interface for sql-warehouse-lite.

Usage:
    warehouse-lite run    --data examples/data --db warehouse.db
    warehouse-lite report --db warehouse.db --output report.xlsx
    warehouse-lite demo
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import pandas as pd

from warehouse_lite.etl import (
    connect,
    get_kpi_by_category,
    get_kpi_by_month,
    get_top_customers,
    run_pipeline,
    write_sample_data,
)
from warehouse_lite.quality import run_quality_checks

HEADER_FILL = "1F4E78"
CURRENCY_FMT = '"$"#,##0.00'
PERCENT_FMT = '0.00"%"'


def build_report(db_path: str | Path, output_path: str | Path) -> Path:
    """Build a formatted multi-sheet KPI/DQ Excel report from the warehouse DB."""
    from openpyxl import load_workbook
    from openpyxl.styles import Font, PatternFill
    from openpyxl.utils import get_column_letter

    db_path = Path(db_path)
    output_path = Path(output_path)
    if not db_path.exists():
        raise FileNotFoundError(f"Warehouse database not found: {db_path}")
    output_path.parent.mkdir(parents=True, exist_ok=True)

    # closing(): sqlite3's own context manager does not close the connection.
    with closing(connect(db_path)) as conn:
        monthly = get_kpi_by_month(conn)
        category = get_kpi_by_category(conn)
        top = get_top_customers(conn, limit=10)
        if _table_exists(conn, "dq_checks"):
            dq = pd.read_sql_query(
                "SELECT check_name, status, failed_rows, total_rows, details, checked_at "
                "FROM dq_checks ORDER BY check_id",
                conn,
            )
        else:
            dq = pd.DataFrame(columns=["check_name", "status", "failed_rows", "total_rows", "details", "checked_at"])

    sheets = {
        "KPI_Monthly": monthly,
        "KPI_Category": category,
        "Top_Customers": top,
        "DQ_Checks": dq,
    }
    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        for sheet_name, frame in sheets.items():
            frame.to_excel(writer, sheet_name=sheet_name, index=False)

    wb = load_workbook(output_path)
    try:
        header_fill = PatternFill(start_color=HEADER_FILL, end_color=HEADER_FILL, fill_type="solid")
        header_font = Font(bold=True, color="FFFFFF")
        pass_fill = PatternFill(start_color="C6EFCE", end_color="C6EFCE", fill_type="solid")
        fail_fill = PatternFill(start_color="FFC7CE", end_color="FFC7CE", fill_type="solid")
        currency_cols = {"revenue", "cost", "gross_profit"}
        percent_cols = {"margin_pct"}
        for sheet_name, frame in sheets.items():
            ws = wb[sheet_name]
            ws.freeze_panes = "A2"
            if ws.max_row >= 1 and ws.max_column >= 1:
                ws.auto_filter.ref = ws.dimensions
            for col_idx, col_name in enumerate(frame.columns, start=1):
                cell = ws.cell(row=1, column=col_idx)
                cell.fill = header_fill
                cell.font = header_font
                letter = get_column_letter(col_idx)
                max_len = len(str(col_name))
                fmt = None
                if col_name in currency_cols:
                    fmt = CURRENCY_FMT
                elif col_name in percent_cols:
                    fmt = PERCENT_FMT
                for row_idx in range(2, ws.max_row + 1):
                    value_cell = ws.cell(row=row_idx, column=col_idx)
                    if value_cell.value is not None:
                        max_len = max(max_len, len(str(value_cell.value)))
                    if fmt and isinstance(value_cell.value, (int, float)):
                        value_cell.number_format = fmt
                    if sheet_name == "DQ_Checks" and col_name == "status":
                        if value_cell.value == "PASS":
                            value_cell.fill = pass_fill
                        elif value_cell.value == "FAIL":
                            value_cell.fill = fail_fill
                ws.column_dimensions[letter].width = min(max_len + 2, 45)
        wb.save(output_path)
    finally:
        wb.close()
    return output_path


def _table_exists(conn, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    return row is not None


def run_demo(data_dir: str | Path = "examples/data", db_path: str | Path = "warehouse.db",
             output: str | Path = "report.xlsx") -> dict:
    """Offline end-to-end demo: generate dirty 2026 data, run ETL, report."""
    counts = write_sample_data(data_dir)
    report = run_pipeline(db_path, data_dir)
    xlsx = build_report(db_path, output)
    summary = {
        "sample_files": counts,
        "rows_loaded": report["rows_loaded"],
        "rows_skipped": report["rows_skipped"],
        "facts_total": report["facts_total"],
        "facts_excluded": report["facts_excluded"],
        "orphan_order_items": report["orphan_order_items"],
        "facts_excluded_by_reason": report["facts_excluded_by_reason"],
        "revenue_total": report["revenue_total"],
        "gross_margin_pct": report["gross_margin_pct"],
        "dq_checks_passed": report["dq_checks_passed"],
        "dq_checks_failed": report["dq_checks_failed"],
        "report": str(xlsx),
    }
    # Verify idempotency inside the demo (second run must not duplicate facts).
    second = run_pipeline(db_path, data_dir)
    summary["second_run"] = {
        "rows_loaded": second["rows_loaded"],
        "rows_skipped": second["rows_skipped"],
        "facts_inserted": second["facts_inserted"],
        "facts_skipped": second["facts_skipped"],
        "facts_total": second["facts_total"],
    }
    return summary


def _cmd_run(args) -> int:
    report = run_pipeline(args.db, args.data)
    print(json.dumps(report, indent=2, default=str))
    return 0


def _cmd_report(args) -> int:
    path = build_report(args.db, args.output)
    print(f"Report written to {path}")
    return 0


def _cmd_demo(args) -> int:
    summary = run_demo(args.data, args.db, args.output)
    print(json.dumps(summary, indent=2, default=str))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="warehouse-lite", description="sql-warehouse-lite ETL CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="Run the raw -> staging -> star ETL pipeline")
    p_run.add_argument("--data", default="examples/data", help="Directory with source CSVs")
    p_run.add_argument("--db", default="warehouse.db", help="SQLite warehouse path")
    p_run.set_defaults(func=_cmd_run)

    p_report = sub.add_parser("report", help="Build formatted Excel KPI report")
    p_report.add_argument("--db", default="warehouse.db", help="SQLite warehouse path")
    p_report.add_argument("--output", default="report.xlsx", help="Output .xlsx path")
    p_report.set_defaults(func=_cmd_report)

    p_demo = sub.add_parser("demo", help="Offline end-to-end demo (generate data, ETL, report)")
    p_demo.add_argument("--data", default="examples/data", help="Directory for generated sample CSVs")
    p_demo.add_argument("--db", default="warehouse.db", help="SQLite warehouse path")
    p_demo.add_argument("--output", default="report.xlsx", help="Output .xlsx path")
    p_demo.set_defaults(func=_cmd_demo)
    return parser


def main(argv=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except (FileNotFoundError, ValueError, sqlite3.Error) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
