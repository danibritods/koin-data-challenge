import polars as pl
import logging
from pipeline.config import GOLD_DIR
from datetime import timedelta

logger = logging.getLogger(__name__)

OUTPUT_COLUMNS = [
    pl.col("customer_id"),
    pl.col("customer_first_name"),
    pl.col("customer_city"),
    pl.col("customer_state"),
    pl.col("customer_status"),
    pl.col("customer_created_at"),
    pl.col("inferred_customer_segment"),
    pl.col("total_orders"),
    pl.col("first_order_date"),
    pl.col("last_order_date"),
    pl.col("gross_order_value"),
    pl.col("recognized_revenue"),
    pl.col("average_order_value"),
    pl.col("days_since_registration_to_first_order"),
    pl.col("is_recent_buyer")
]

def _model(mart_orders_enriched: pl.DataFrame) -> pl.DataFrame:
    # Âncora para o cálculo de is_recent_buyer é a data máxima de pedido em todo o dataset
    max_order_date = mart_orders_enriched.select(pl.col("order_date").max()).item()
    if max_order_date is None:
        return pl.DataFrame()

    threshold_date = max_order_date - timedelta(days=30)

    grouped = mart_orders_enriched.group_by([
        "customer_id",
        "customer_first_name",
        "customer_city",
        "customer_state",
        "customer_status",
        "inferred_customer_segment",
        "customer_created_at"
    ]).agg([
        pl.len().cast(pl.Int64).alias("total_orders"),
        pl.col("order_date").min().alias("first_order_date"),
        pl.col("order_date").max().alias("last_order_date"),
        pl.col("amount").sum().alias("gross_order_value"),
        pl.col("amount").filter(pl.col("is_revenue_recognized")).sum().alias("recognized_revenue"),
        pl.col("amount").mean().cast(pl.Decimal(precision=18, scale=2)).alias("average_order_value"),
    ])

    return grouped.with_columns([
        (pl.col("first_order_date") - pl.col("customer_created_at")).dt.total_days().alias("days_since_registration_to_first_order"),
        (pl.col("last_order_date") >= threshold_date).alias("is_recent_buyer")
    ]).select(OUTPUT_COLUMNS).sort("customer_id")

def materialize():
    mart_orders_enriched = pl.read_parquet(GOLD_DIR / "mart_orders_enriched.parquet")
    buyer_metrics = _model(mart_orders_enriched)

    buyer_metrics.write_parquet(GOLD_DIR / "buyer_metrics.parquet")
    buyer_metrics.write_csv(GOLD_DIR / "buyer_metrics.csv")
    logger.info(f"buyer_metrics: {len(buyer_metrics)} rows")
