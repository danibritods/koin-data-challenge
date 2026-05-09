from pathlib import Path
import os

_BASE = Path(os.getenv("PIPELINE_DATA_DIR", "data"))

RAW_DIR        = _BASE / "00_raw"
BRONZE_DIR     = _BASE / "01_bronze"
SILVER_DIR     = _BASE / "02_silver"
GOLD_DIR       = _BASE / "03_gold"
QUARANTINE_DIR = _BASE / "quarantine"

