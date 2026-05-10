import polars as pl
import logging
from pipeline.config import BRONZE_DIR, SILVER_DIR, QUARANTINE_DIR
from pipeline.types import TransformResult
from pipeline.assets import pl_parse_dates, pl_transformed_at, pl_validate_categorical_values

logger = logging.getLogger(__name__)

VALID_CATEGORICAL_VALUES = {
    "status": ("paid", "refunded", "cancelled"),
    "payment_method": ("debit_card", "credit_card", "pix", "boleto"),
}

OUTPUT_COLUMNS = [
    pl.col("order_id"),
    pl.col("customer_id"),
    pl.col("order_date_clean").alias("order_date"),
    pl.col("amount_clean").alias("amount"),
    pl.col("payment_method"),
    pl.col("status"),
    pl.col("_source_file"),
    pl.col("_ingested_at"),
    pl_transformed_at(),
]

def _transform(orders: pl.DataFrame) -> TransformResult:
    transformed = (
        orders
        .with_columns(
            order_date_clean=pl_parse_dates("order_date"),
            amount_clean=pl.col("amount").str.replace(",", ".")
                .cast(pl.Decimal(precision=18, scale=2), strict=False),
        )
        .unique()
        .with_columns(
            anomalies=pl.concat_list([
                pl.when(pl.col("order_id").is_null())
                .then(pl.lit("missing_order_id"))
                .otherwise(pl.lit(None)),

                pl.when(pl.col("customer_id").is_null())
                .then(pl.lit("missing_customer_id"))
                .otherwise(pl.lit(None)),

                pl.when(pl.col("amount_clean").is_null())
                .then(pl.lit("missing_amount"))
                .otherwise(pl.lit(None)),

                # duplicatas que restarem pós unique apresentam campos inconsistentes entre si
                pl.when(pl.col("order_id").is_duplicated())
                .then(pl.lit("inconsistent_duplicate"))
                .otherwise(pl.lit(None)),

                pl.when(pl.col("order_date_clean").is_null())
                .then(pl.lit("invalid_date"))
                .otherwise(pl.lit(None)),

                pl.when(pl.col("amount_clean") < 0)
                .then(pl.lit("negative_amount"))
                .otherwise(pl.lit(None)),

                *pl_validate_categorical_values(VALID_CATEGORICAL_VALUES),

            ]).list.drop_nulls()
        )
        .with_columns(is_anomaly=pl.col("anomalies").list.len() > 0)
    )

    return TransformResult(
        clean=transformed.filter(~pl.col("is_anomaly")),
        quarantine=transformed.filter(pl.col("is_anomaly")),
    )

def materialize():
    orders = pl.read_parquet(BRONZE_DIR / "orders.parquet")
    orders_clean, orders_to_review = _transform(orders)

    orders_clean.select(OUTPUT_COLUMNS).write_parquet(SILVER_DIR / "orders.parquet")
    orders_to_review.write_parquet(QUARANTINE_DIR / "orders_with_anomalies.parquet")

    logger.info(
        f"orders: {len(orders)} → {len(orders_clean)} clean, "
        f"{len(orders_to_review)} quarantined"
    )