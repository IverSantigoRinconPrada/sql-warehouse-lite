"""CLI tests: run/report/demo commands and Excel formatting."""
from openpyxl import load_workbook

from warehouse_lite.cli import build_report, main, run_demo
from warehouse_lite.etl import run_pipeline


def test_cli_run_command(tmp_path, dirty_data, capsys):
    db = tmp_path / "wh.db"
    assert main(["run", "--data", str(dirty_data), "--db", str(db)]) == 0
    out = capsys.readouterr().out
    assert '"facts_total": 4' in out
    assert db.exists()


def test_cli_report_sheets_and_formatting(tmp_path, clean_data):
    db = tmp_path / "wh.db"
    run_pipeline(db, clean_data)
    xlsx = tmp_path / "report.xlsx"
    assert main(["report", "--db", str(db), "--output", str(xlsx)]) == 0
    wb = load_workbook(xlsx)
    assert wb.sheetnames == ["KPI_Monthly", "KPI_Category", "Top_Customers", "DQ_Checks"]
    ws = wb["KPI_Monthly"]
    assert ws.freeze_panes == "A2"
    assert ws.cell(row=1, column=1).fill.start_color.rgb.endswith("1F4E78")
    headers = [c.value for c in ws[1]]
    revenue_col = headers.index("revenue") + 1
    assert "$" in ws.cell(row=2, column=revenue_col).number_format
    assert wb["Top_Customers"].max_row >= 2
    assert wb["DQ_Checks"].max_row >= 2


def test_build_report_missing_db_raises(tmp_path):
    import pytest

    with pytest.raises(FileNotFoundError):
        build_report(tmp_path / "missing.db", tmp_path / "r.xlsx")
    assert main(["report", "--db", str(tmp_path / "missing.db"),
                 "--output", str(tmp_path / "r.xlsx")]) == 2


def test_cli_demo_offline_end_to_end(tmp_path, capsys):
    data_dir = tmp_path / "examples" / "data"
    db = tmp_path / "warehouse.db"
    xlsx = tmp_path / "report.xlsx"
    assert main(["demo", "--data", str(data_dir), "--db", str(db), "--output", str(xlsx)]) == 0
    out = capsys.readouterr().out
    assert '"facts_total"' in out
    assert db.exists() and xlsx.exists()
    for name in ("customers.csv", "products.csv", "orders.csv", "order_items.csv"):
        assert (data_dir / name).exists()


def test_run_demo_is_idempotent(tmp_path):
    summary = run_demo(tmp_path / "data", tmp_path / "wh.db", tmp_path / "report.xlsx")
    assert summary["rows_loaded"] > 0
    assert summary["facts_total"] > 0
    second = summary["second_run"]
    assert second["rows_loaded"] == 0
    assert second["facts_inserted"] == 0
    assert second["facts_total"] == summary["facts_total"]
