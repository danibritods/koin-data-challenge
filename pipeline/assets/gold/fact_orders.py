import polars as pl
import logging
from pipeline.config import SILVER_DIR, GOLD_DIR

logger = logging.getLogger(__name__)

OUTPUT_COLUMNS = [
    pl.col("order_id"),
    pl.col("customer_id"),
    pl.col("order_date"),
    pl.col("amount"),
    pl.col("payment_method"),
    pl.col("status"),
    pl.col("order_date").dt.strftime("%Y-%m").alias("year_month"), # Facilita BI
]

def _model(orders: pl.DataFrame) -> pl.DataFrame:
    return orders.select(OUTPUT_COLUMNS).sort(by="order_id")

def materialize():
    df = _model(pl.read_parquet(SILVER_DIR / "orders.parquet"))
    df.write_parquet(GOLD_DIR / "fact_orders.parquet")
    df.write_csv(GOLD_DIR / "fact_orders.csv")
    logger.info(f"fact_orders: {len(df)} rows")