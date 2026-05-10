import polars as pl
from datetime import datetime, timezone

def pl_transformed_at() -> pl.Expr:
    return pl.lit(datetime.now(timezone.utc).isoformat()).alias("_transformed_at")

def pl_parse_dates(column: str) -> pl.Expr:
    return pl.coalesce([
        pl.col(column).str.to_date("%Y-%m-%d", strict=False),
        pl.col(column).str.to_date("%Y/%m/%d", strict=False),
        pl.col(column).str.to_date("%d/%m/%Y", strict=False),
    ])

def pl_validate_categorical_values(mapping: dict[str, tuple]) -> list[pl.Expr]:
    return [
        pl.when(pl.col(column).is_null() | ~pl.col(column).is_in(allowed))
        .then(pl.lit(f"invalid_{column}"))
        .otherwise(pl.lit(None))
        for column, allowed in mapping.items()
    ]
