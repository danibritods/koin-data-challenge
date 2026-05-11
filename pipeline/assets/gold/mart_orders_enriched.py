import polars as pl
import logging
from pipeline.config import GOLD_DIR, QUARANTINE_DIR
from pipeline.types import TransformResult

logger = logging.getLogger(__name__)

OUTPUT_COLUMNS = [
    pl.col("order_id"),
    pl.col("customer_id"),
    pl.col("order_date"),
    pl.col("amount"),
    pl.col("payment_method"),
    pl.col("status"),
    pl.col("year_month"),

    pl.col("first_name").alias("customer_first_name"),
    pl.col("email_domain").alias("customer_email_domain"),
    pl.col("phone_ddd").alias("customer_phone_ddd"),
    pl.col("city").alias("customer_city"),
    pl.col("state").alias("customer_state"),
    pl.col("created_at").alias("customer_created_at"),
    pl.col("customer_status"),
    pl.col("inferred_customer_segment"),

    (pl.col("order_date") == pl.col("order_date").min().over("customer_id")).alias("is_first_order"),
    (pl.col("order_date") - pl.col("created_at")).dt.total_days().alias("days_since_registration_at_order"),
    (pl.col("status") == "paid").alias("is_revenue_recognized")
]

def _model(dim_customers: pl.DataFrame, fact_orders: pl.DataFrame) -> TransformResult:
    joined = fact_orders.join(
        dim_customers.rename({"status": "customer_status"}),
        on="customer_id",
        how="inner"
    )

    with_anomalies = joined.with_columns(
        anomalies=pl.when(pl.col("order_date") < pl.col("created_at"))
        .then(pl.lit(["order_before_customer_created"]))
        .otherwise(pl.lit(None))
    ).with_columns(
        is_anomaly=pl.col("anomalies").is_not_null()
    )

    clean = with_anomalies.filter(~pl.col("is_anomaly")).select(OUTPUT_COLUMNS)
    quarantine = with_anomalies.filter(pl.col("is_anomaly"))

    return TransformResult(clean=clean, quarantine=quarantine)

def materialize():
    dim_customers = pl.read_parquet(GOLD_DIR / "dim_customers.parquet")
    fact_orders = pl.read_parquet(GOLD_DIR / "fact_orders.parquet")

    result = _model(dim_customers, fact_orders)

    result.clean.write_parquet(GOLD_DIR / "mart_orders_enriched.parquet")
    result.clean.write_csv(GOLD_DIR / "mart_orders_enriched.csv")
    
    result.quarantine.write_parquet(QUARANTINE_DIR / "mart_orders_anomalies.parquet")
    
    logger.info(
        f"mart_orders_enriched: {len(result.clean)} rows clean, "
        f"{len(result.quarantine)} quarantined"
    )