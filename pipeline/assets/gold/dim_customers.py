import polars as pl
import logging
from pipeline.config import SILVER_DIR, GOLD_DIR

logger = logging.getLogger(__name__)

CORPORATE_DOMAINS = {"empresa.com.br"}
PERSONAL_DOMAINS = {"gmail.com", "outlook.com", "hotmail.com", "yahoo.com", "email.com"}

_infer_customer_segment_expression = (pl.when(pl.col("email_domain").is_in(CORPORATE_DOMAINS))
                                    .then(pl.lit("corporate"))
                                    .when(pl.col("email_domain").is_in(PERSONAL_DOMAINS))
                                    .then(pl.lit("personal"))
                                    .otherwise(pl.lit("unknown"))
                                    .alias("inferred_customer_segment"))


OUTPUT_COLUMNS = [
    pl.col("customer_id"),
    pl.col("first_name"),
    pl.col("email_domain"),
    pl.col("phone_ddd"),
    pl.col("city"),
    pl.col("state"),
    pl.col("created_at"),
    pl.col("status"),
    _infer_customer_segment_expression
]

def _model(customers: pl.DataFrame) -> pl.DataFrame:
    return customers.select(OUTPUT_COLUMNS).sort(by="customer_id")

def materialize():
    df = _model(pl.read_parquet(SILVER_DIR / "customers_analytics.parquet"))
    df.write_parquet(GOLD_DIR / "dim_customers.parquet")
    df.write_csv(GOLD_DIR / "dim_customers.csv")
    logger.info(f"dim_customers: {len(df)} rows")