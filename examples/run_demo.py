"""Offline end-to-end demo: generate data, run ETL twice, build Excel report.

Usage:
    python examples/run_demo.py [--data examples/data] [--db warehouse.db] [--output report.xlsx]
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from warehouse_lite.cli import run_demo  # noqa: E402


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Run the offline sql-warehouse-lite demo")
    parser.add_argument("--data", default=str(ROOT / "examples" / "data"))
    parser.add_argument("--db", default=str(ROOT / "warehouse.db"))
    parser.add_argument("--output", default=str(ROOT / "report.xlsx"))
    args = parser.parse_args(argv)
    summary = run_demo(args.data, args.db, args.output)
    print(json.dumps(summary, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
