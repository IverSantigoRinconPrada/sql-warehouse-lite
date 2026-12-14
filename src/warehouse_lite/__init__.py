"""sql-warehouse-lite: single-file SQLite layered warehouse ETL.

Layers: raw -> staging -> star schema (dim_customer, dim_product,
dim_date, fact_sales) with data-quality checks and SQL KPI queries.
"""
from warehouse_lite.etl import (
    connect,
    get_gross_margin_pct,
    get_kpi_by_category,
    get_kpi_by_month,
    get_top_customers,
    gross_margin_pct,
    kpi_by_category,
    kpi_by_month,
    run_pipeline,
    top_customers,
    write_sample_data,
)
from warehouse_lite.quality import run_quality_checks

__version__ = "0.1.0"
__author__ = "Iver Santiago Rincon Prada"

__all__ = [
    "__version__",
    "__author__",
    "run_pipeline",
    "run_quality_checks",
    "connect",
    "get_kpi_by_month",
    "get_kpi_by_category",
    "get_top_customers",
    "get_gross_margin_pct",
    "kpi_by_month",
    "kpi_by_category",
    "top_customers",
    "gross_margin_pct",
    "write_sample_data",
]
