import polars as pl
from typing import NamedTuple
from pipeline.config import BRONZE_DIR, SILVER_DIR, QUARANTINE_DIR
from datetime import datetime, timezone

class TransformResult(NamedTuple):
    clean: pl.DataFrame
    quarantine: pl.DataFrame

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
    pl.lit(datetime.now(timezone.utc).isoformat()).alias("_transformed_at"),
]

def _transform(orders: pl.DataFrame) -> TransformResult:

    categorical_checks = [
        pl.when(pl.col(col).is_null() | ~pl.col(col).is_in(valid_values))
        .then(pl.lit(f"invalid_{col}"))
        .otherwise(pl.lit(None))
        for col, valid_values in VALID_CATEGORICAL_VALUES.items()
    ]

    transformed = (
        orders
        .with_columns(
            order_date_clean=pl.coalesce([
                pl.col("order_date").str.to_date("%Y-%m-%d", strict=False),
                pl.col("order_date").str.to_date("%Y/%m/%d", strict=False),
                pl.col("order_date").str.to_date("%d/%m/%Y", strict=False),
            ]),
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

                *categorical_checks,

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