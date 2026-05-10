import polars as pl
from datetime import datetime, timezone
from pipeline.config import RAW_DIR, BRONZE_DIR
import logging
logger = logging.getLogger(__name__)

FILE_MAP = {
    "BRA - Cientista de dados - Customers .csv": "customers",
    "BRA - Cientista de dados - Orders .csv": "orders",
}

def _ingest(source_name: str, target_name: str) -> pl.DataFrame:
    source_path = RAW_DIR / source_name

    df = pl.read_csv(source_path, infer_schema_length=0)  # tudo string

    df = df.with_columns([
        pl.lit(target_name).alias("_source_file"),
        pl.lit(datetime.now(timezone.utc).isoformat()).alias("_ingested_at"),
    ])

    output_path = BRONZE_DIR / f"{target_name}.parquet"
    df.write_parquet(output_path)

    logger.info(f"[ingest] {source_name} → {output_path} ({len(df)} rows)")
    return df

def run():
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    for source, target in FILE_MAP.items():
        _ingest(source, target)