from pathlib import Path
from typing import NamedTuple
import polars as pl

BRONZE_DIR = Path("data/01_bronze")
SILVER_DIR = Path("data/02_silver")
QUARANTINE_DIR = Path("data/quarantine")

class TriageResult(NamedTuple):
    clean: pl.DataFrame
    quarantine: pl.DataFrame

def clean_orders(orders: pl.DataFrame) -> TriageResult:
    categorical_columns_valid_values = {
        "status": ("paid", "refunded", "cancelled"),
        "payment_method": ("debit_card", "credit_card", "pix", "boleto"),
    }

    orders = orders.with_columns(
        order_date_clean = pl.coalesce([
            pl.col("order_date").str.to_date("%Y-%m-%d",strict=False),
            pl.col("order_date").str.to_date("%Y/%m/%d",strict=False),
            pl.col("order_date").str.to_date("%d/%m/%Y",strict=False),
        ]),
        amount_clean = pl.col("amount").str.replace(",", ".")
            .cast(pl.Decimal(precision=18, scale=2),strict=False),
    )

    categorical_checks = [
        pl.when(pl.col(col).is_null() | ~pl.col(col).is_in(valid_values))
        .then(pl.lit(f"invalid_{col}"))
        .otherwise(pl.lit(None))
        for col, valid_values in categorical_columns_valid_values.items()
    ]

    orders = orders.unique().with_columns(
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

            *categorical_checks

        ]).list.drop_nulls() 
    )

    orders = orders.with_columns(
        is_anomaly = pl.col("anomalies").list.len() > 0,
    )
    
    orders_to_review = orders.filter(pl.col("is_anomaly")) 

    orders_clean = orders\
        .filter(~pl.col("is_anomaly"))\
        .select([
            pl.col("order_id"),
            pl.col("customer_id"),
            pl.col("order_date_clean").alias("order_date"),
            pl.col("amount_clean").alias("amount"),
            pl.col("payment_method"),
            pl.col("status"),
        ])

    return TriageResult(clean=orders_clean, quarantine=orders_to_review)

def process_orders():
    orders = pl.read_parquet(BRONZE_DIR / "orders.parquet")
    orders_clean, orders_to_review = clean_orders(orders)

    orders_clean.write_parquet(SILVER_DIR / "orders.parquet")
    orders_to_review.write_parquet(QUARANTINE_DIR / "silver_orders_with_anomalies.parquet")

def run():
    SILVER_DIR.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
    process_orders()
    
if __name__ == "__main__":
    run()
