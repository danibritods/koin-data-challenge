import pytest
import polars as pl
from datetime import date
from decimal import Decimal


_LINEAGE = {
    "_source_file": "test",
    "_ingested_at": "2024-01-01T00:00:00+00:00",
}

@pytest.fixture
def make_bronze_order():
    def _make(**overrides):
        row = {
            "order_id": "O001",
            "customer_id": "C001",
            "order_date": "2024-01-15",
            "amount": "100.00",
            "payment_method": "pix",
            "status": "paid",
            **_LINEAGE,
        }
        row.update(overrides)
        df = pl.DataFrame({k: [v] for k, v in row.items()})
        return df.cast({col: pl.String for col in df.columns})
    return _make


@pytest.fixture
def make_bronze_customer():
    def _make(**overrides):
        row = {
            "customer_id": "C001",
            "cpf_hash": "abc123",
            "name": "Ana Maria Silva",
            "email": "ana@gmail.com",
            "phone": "11999887766",
            "city": "São Paulo",
            "state": "SP",
            "created_at": "2024-01-01",
            "status": "active",
            **_LINEAGE,
        }
        row.update(overrides)
        df = pl.DataFrame({k: [v] for k, v in row.items()})
        return df.cast({col: pl.String for col in df.columns})
    return _make



@pytest.fixture
def silver_orders():
    return pl.DataFrame({
        "order_id": ["O001", "O002", "O003", "O004"],
        "customer_id": ["C001", "C001", "C002", "C002"],
        "order_date": [date(2024, 1, 15), date(2024, 3, 10), date(2024, 2, 20), date(2024, 5, 1)],
        "amount": [Decimal("100.00"), Decimal("250.00"), Decimal("73.18"), Decimal("500.00")],
        "payment_method": ["pix", "credit_card", "boleto", "pix"],
        "status": ["paid", "refunded", "paid", "cancelled"],
        "_source_file": ["orders"] * 4,
        "_ingested_at": ["2024-01-01T00:00:00+00:00"] * 4,
        "_transformed_at": ["2024-01-01T00:00:00+00:00"] * 4,
    }).cast({"amount": pl.Decimal(precision=18, scale=2)})


@pytest.fixture
def silver_customers_analytics():
    return pl.DataFrame({
        "customer_id": ["C001", "C002"],
        "first_name": ["Ana", "João"],
        "email_domain": ["gmail.com", "empresa.com.br"],
        "phone_ddd": ["11", "21"],
        "city": ["São Paulo", "Rio de Janeiro"],
        "state": ["SP", "RJ"],
        "created_at": [date(2024, 1, 1), date(2024, 1, 10)],
        "status": ["active", "active"],
        "_source_file": ["customers"] * 2,
        "_ingested_at": ["2024-01-01T00:00:00+00:00"] * 2,
        "_transformed_at": ["2024-01-01T00:00:00+00:00"] * 2,
    })
