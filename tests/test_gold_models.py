import polars as pl
import pytest
from datetime import date
from decimal import Decimal

from pipeline.assets.gold.fact_orders import _model as model_fact_orders
from pipeline.assets.gold.dim_customers import _model as model_dim_customers
from pipeline.assets.gold.mart_orders_enriched import _model as model_mart
from pipeline.assets.gold.buyer_metrics import _model as model_buyer_metrics
from tests.schemas import GoldFactOrdersSchema, GoldDimCustomersSchema, GoldMartOrdersEnrichedSchema, GoldBuyerMetricsSchema


class TestFactOrders:
    def test_year_month_derived(self, silver_orders):
        result = model_fact_orders(silver_orders)
        year_months = result["year_month"].to_list()
        assert "2024-01" in year_months
        assert "2024-02" in year_months
        assert "2024-03" in year_months
        assert "2024-05" in year_months

    def test_lineage_columns_stripped(self, silver_orders):
        result = model_fact_orders(silver_orders)
        assert "_source_file" not in result.columns
        assert "_ingested_at" not in result.columns
        assert "_transformed_at" not in result.columns

    def test_sorted_by_order_id(self, silver_orders):
        result = model_fact_orders(silver_orders)
        ids = result["order_id"].to_list()
        assert ids == sorted(ids)

    def test_schema(self, silver_orders):
        result = model_fact_orders(silver_orders)
        GoldFactOrdersSchema.validate(result)


class TestDimCustomers:
    def test_personal_segment(self, silver_customers_analytics):
        result = model_dim_customers(silver_customers_analytics)
        gmail_row = result.filter(pl.col("customer_id") == "C001")
        assert gmail_row["inferred_customer_segment"][0] == "personal"

    def test_corporate_segment(self, silver_customers_analytics):
        result = model_dim_customers(silver_customers_analytics)
        corp_row = result.filter(pl.col("customer_id") == "C002")
        assert corp_row["inferred_customer_segment"][0] == "corporate"

    def test_unknown_segment(self, silver_customers_analytics):
        df = silver_customers_analytics.with_columns(
            email_domain=pl.lit("obscure-domain.xyz")
        )
        result = model_dim_customers(df)
        assert result["inferred_customer_segment"][0] == "unknown"

    def test_lineage_columns_stripped(self, silver_customers_analytics):
        result = model_dim_customers(silver_customers_analytics)
        assert "_source_file" not in result.columns
        assert "_ingested_at" not in result.columns
        assert "_transformed_at" not in result.columns

    def test_schema(self, silver_customers_analytics):
        result = model_dim_customers(silver_customers_analytics)
        GoldDimCustomersSchema.validate(result)


class TestMartOrdersEnriched:
    def _build_mart(self, silver_orders, silver_customers_analytics):
        fact = model_fact_orders(silver_orders)
        dim = model_dim_customers(silver_customers_analytics)
        return model_mart(dim, fact).clean

    def test_is_first_order(self, silver_orders, silver_customers_analytics):
        mart = self._build_mart(silver_orders, silver_customers_analytics)
        # C001's first order is O001 (2024-01-15)
        first = mart.filter(pl.col("order_id") == "O001")
        assert first["is_first_order"][0] is True

        not_first = mart.filter(pl.col("order_id") == "O002")
        assert not_first["is_first_order"][0] is False

    def test_days_since_registration(self, silver_orders, silver_customers_analytics):
        mart = self._build_mart(silver_orders, silver_customers_analytics)
        # C001 registered 2024-01-01, ordered O001 on 2024-01-15 → 14 days
        row = mart.filter(pl.col("order_id") == "O001")
        assert row["days_since_registration_at_order"][0] == 14

    def test_is_revenue_recognized(self, silver_orders, silver_customers_analytics):
        mart = self._build_mart(silver_orders, silver_customers_analytics)
        paid = mart.filter(pl.col("order_id") == "O001")
        assert paid["is_revenue_recognized"][0] is True

        refunded = mart.filter(pl.col("order_id") == "O002")
        assert refunded["is_revenue_recognized"][0] is False

    def test_customer_columns_prefixed(self, silver_orders, silver_customers_analytics):
        mart = self._build_mart(silver_orders, silver_customers_analytics)
        assert "customer_first_name" in mart.columns
        assert "customer_city" in mart.columns
        assert "customer_state" in mart.columns
        assert "inferred_customer_segment" in mart.columns

    def test_schema(self, silver_orders, silver_customers_analytics):
        mart = self._build_mart(silver_orders, silver_customers_analytics)
        GoldMartOrdersEnrichedSchema.validate(mart)

class TestBuyerMetrics:
    def _build_buyer_metrics(self, silver_orders, silver_customers_analytics):
        fact = model_fact_orders(silver_orders)
        dim = model_dim_customers(silver_customers_analytics)
        mart = model_mart(dim, fact).clean
        return model_buyer_metrics(mart)

    def test_recent_buyer(self, silver_orders, silver_customers_analytics):
        buyer_metrics = self._build_buyer_metrics(silver_orders, silver_customers_analytics)
        
        # Max order date in silver_orders fixture is 2024-05-01
        # C001 last order date is 2024-03-10 (< 2024-04-01) -> False
        # C002 last order date is 2024-05-01 (>= 2024-04-01) -> True
        
        c001 = buyer_metrics.filter(pl.col("customer_id") == "C001")
        assert c001["is_recent_buyer"][0] is False

        c002 = buyer_metrics.filter(pl.col("customer_id") == "C002")
        assert c002["is_recent_buyer"][0] is True

    def test_metrics_aggregations(self, silver_orders, silver_customers_analytics):
        buyer_metrics = self._build_buyer_metrics(silver_orders, silver_customers_analytics)
        
        c001 = buyer_metrics.filter(pl.col("customer_id") == "C001")
        assert c001["total_orders"][0] == 2
        assert c001["gross_order_value"][0] == Decimal("350.00")
        assert c001["recognized_revenue"][0] == Decimal("100.00") # only O001 is paid

    def test_schema(self, silver_orders, silver_customers_analytics):
        buyer_metrics = self._build_buyer_metrics(silver_orders, silver_customers_analytics)
        GoldBuyerMetricsSchema.validate(buyer_metrics)

