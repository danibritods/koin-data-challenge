import polars as pl
from pathlib import Path
from datetime import datetime, timezone

RAW_DIR = Path("data/00_raw")
BRONZE_DIR = Path("data/01_bronze")

FILE_MAP = {
    "BRA - Cientista de dados - Customers .csv": "customers",
    "BRA - Cientista de dados - Orders .csv": "orders",
}

def ingest(source_name: str, target_name: str) -> pl.DataFrame:
    source_path = RAW_DIR / source_name

    df = pl.read_csv(source_path, infer_schema_length=0)  # tudo string

    df = df.with_columns([
        pl.lit(target_name).alias("_source_file"),
        pl.lit(datetime.now(timezone.utc).isoformat()).alias("_ingested_at"),
    ])

    output_path = BRONZE_DIR / f"{target_name}.parquet"
    df.write_parquet(output_path)

    print(f"[ingest] {source_name} → {output_path} ({len(df)} rows)")
    return df

def run():
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    for source, target in FILE_MAP.items():
        ingest(source, target)

if __name__ == "__main__":
    run()