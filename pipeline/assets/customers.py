import polars as pl
from typing import NamedTuple
from pipeline.config import BRONZE_DIR, SILVER_DIR, QUARANTINE_DIR
from datetime import datetime, timezone

class TransformResult(NamedTuple):
    clean: pl.DataFrame
    quarantine: pl.DataFrame

VALID_CATEGORICAL_VALUES = {
    "status": ("active", "inactive", "blocked"),
}

OUTPUT_COLUMNS_OPERATIONAL = [
    pl.col("customer_id"),
    pl.col("cpf_hash"),
    pl.col("name"),
    pl.col("email"),
    pl.col("phone"),
    pl.col("city"),
    pl.col("state"),
    pl.col("created_at_clean").alias("created_at"),
    pl.col("status"),
    pl.col("first_name"),
    pl.col("email_domain"),
    pl.col("phone_ddd"),
    pl.col("_source_file"),
    pl.col("_ingested_at"),
    pl.lit(datetime.now(timezone.utc).isoformat()).alias("_transformed_at"),
]

OUTPUT_COLUMNS_ANALYTICS = [
    pl.col("customer_id"),
    pl.col("first_name"),
    pl.col("email_domain"),
    pl.col("phone_ddd"),
    pl.col("city"),
    pl.col("state"),
    pl.col("created_at_clean").alias("created_at"),
    pl.col("status"),
    pl.col("_source_file"),
    pl.col("_ingested_at"),
    pl.lit(datetime.now(timezone.utc).isoformat()).alias("_transformed_at"),
]

def _transform(customers: pl.DataFrame) -> TransformResult:

    categorical_checks = [
        pl.when(pl.col(col).is_null() | ~pl.col(col).is_in(valid_values))
        .then(pl.lit(f"invalid_{col}"))
        .otherwise(pl.lit(None))
        for col, valid_values in VALID_CATEGORICAL_VALUES.items()
    ]

    transformed = (
        customers
        .with_columns(
            created_at_clean=pl.coalesce([
                pl.col("created_at").str.to_date("%Y-%m-%d", strict=False),
                pl.col("created_at").str.to_date("%Y/%m/%d", strict=False),
                pl.col("created_at").str.to_date("%d/%m/%Y", strict=False),
            ]),
            # TODO processar nomes compostos corretamente,
            # acredito que precisaria de um dicionário 
            # ou ajuste upstream para enviar o primeiro nome separado
            first_name=pl.col("name").str.split(" ").list.get(0),
            email_domain=pl.col("email").str.split("@").list.get(1),
            phone_ddd=pl.col("phone").str.slice(0,2),

        )
        .unique()
        .with_columns(
            anomalies=pl.concat_list([
                pl.when(pl.col("customer_id").is_null())
                .then(pl.lit("missing_customer_id"))
                .otherwise(pl.lit(None)),

                pl.when(pl.col("customer_id").is_duplicated())
                .then(pl.lit("inconsistent_duplicate"))
                .otherwise(pl.lit(None)),

                pl.when(pl.col("cpf_hash").is_null())
                .then(pl.lit("missing_cpf_hash"))
                .otherwise(pl.lit(None)),

                pl.when(pl.col("cpf_hash").is_duplicated())
                .then(pl.lit("duplicate_cpf_hash"))
                .otherwise(pl.lit(None)),

                pl.when(pl.col("name").is_null())
                .then(pl.lit("missing_name"))
                .otherwise(pl.lit(None)),

                # pl.when(pl.col("email").is_null())
                # .then(pl.lit("missing_email"))
                # .otherwise(pl.lit(None)),

                # pl.when(pl.col("phone").is_null())
                # .then(pl.lit("missing_phone"))
                # .otherwise(pl.lit(None)),

                # pl.when(pl.col("city").is_null())
                # .then(pl.lit("missing_city"))
                # .otherwise(pl.lit(None)),

                # pl.when(pl.col("state").is_null())
                # .then(pl.lit("missing_state"))
                # .otherwise(pl.lit(None)),

                pl.when(pl.col("created_at_clean").is_null())
                .then(pl.lit("invalid_date"))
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
    customers = pl.read_parquet(BRONZE_DIR / "customers.parquet")
    customers_clean, customers_to_review = _transform(customers)

    customers_clean.select(OUTPUT_COLUMNS_OPERATIONAL).write_parquet(SILVER_DIR / "customers_operational.parquet")
    customers_clean.select(OUTPUT_COLUMNS_ANALYTICS).write_parquet(SILVER_DIR / "customers_analytics.parquet")

    customers_to_review.write_parquet(QUARANTINE_DIR / "customers_with_anomalies.parquet")