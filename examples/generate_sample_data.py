"""Generate dirty 2026 sample CSVs into examples/data (deterministic, offline).

The generated files intentionally contain duplicate rows, whitespace-padded
fields, mixed date formats, invalid dates (e.g. 2026-99-99), invalid emails,
and bad amounts/quantities so the staging cleaning and DQ checks are visible.

Usage:
    python examples/generate_sample_data.py [--data examples/data]
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from warehouse_lite.etl import write_sample_data  # noqa: E402


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Generate dirty 2026 sample data")
    parser.add_argument("--data", default=str(ROOT / "examples" / "data"))
    args = parser.parse_args(argv)
    counts = write_sample_data(args.data)
    print(json.dumps(counts, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
