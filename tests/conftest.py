"""Shared fixtures: small 2026 shop CSVs (clean variant and dirty variant)."""
import pandas as pd
import pytest


def write_shop_data(data_dir, dirty=True):
    data_dir.mkdir(parents=True, exist_ok=True)
    customers = [
        ["C001", "Ana Torres", "ana@example.com", "Bogota", "Colombia", "Retail"],
        ["C002", "Bruno Diaz", "bruno@example.com", "Medellin", "Colombia", "Wholesale"],
        ["C001", " Ana Torres ", " ANA@EXAMPLE.COM ", "Bogota", "Colombia", "Retail"],
    ]
    if dirty:
        customers.append(["C003", "Carlos Ruiz", "carlos-at-example.com", "Cali", "Colombia", "Retail"])
    pd.DataFrame(customers, columns=["customer_id", "customer_name", "email", "city", "country", "segment"]).to_csv(
        data_dir / "customers.csv", index=False
    )

    products = [
        ["P001", "Laptop Pro", "Electronics", "Computers", "800.00"],
        ["P002", "Mouse", "Electronics", "Accessories", "$25.50"],
        ["P001", "Laptop Pro", "Electronics", "Computers", "800.00"],
    ]
    pd.DataFrame(products, columns=["product_id", "product_name", "category", "sub_category", "unit_cost"]).to_csv(
        data_dir / "products.csv", index=False
    )

    orders = [
        ["O001", "C001", "2026-01-15", "completed"],
        ["O002", "C002", "2026-02-10", "completed"],
        ["O003", "C001", "03/05/2026", "completed"],
        ["O001", "C001", "2026-01-15", "completed"],
    ]
    if dirty:
        orders.append(["O004", "C002", "2026-99-99", "completed"])
    pd.DataFrame(orders, columns=["order_id", "customer_id", "order_date", "status"]).to_csv(
        data_dir / "orders.csv", index=False
    )

    items = [
        ["O001", "I001", "P001", "2", "1200.00"],
        ["O001", "I002", "P002", "1", "50.00"],
        ["O002", "I003", "P002", "2", "50.00"],
        ["O003", "I004", "P001", "1", "1200.00"],
        ["O001", "I001", "P001", "2", "1200.00"],
    ]
    if dirty:
        items.append(["O001", "I005", "P002", "abc", "50.00"])
        items.append(["O002", "I006", "P002", "1", "N/A"])
        items.append(["O004", "I007", "P001", "1", "1200.00"])
    pd.DataFrame(items, columns=["order_id", "order_item_id", "product_id", "quantity", "unit_price"]).to_csv(
        data_dir / "order_items.csv", index=False
    )
    return data_dir


@pytest.fixture()
def dirty_data(tmp_path):
    return write_shop_data(tmp_path / "data", dirty=True)


@pytest.fixture()
def clean_data(tmp_path):
    return write_shop_data(tmp_path / "data", dirty=False)
