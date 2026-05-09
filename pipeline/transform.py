from pipeline.assets import orders
from pipeline.config import SILVER_DIR, QUARANTINE_DIR

def run():
    SILVER_DIR.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
    orders.materialize()