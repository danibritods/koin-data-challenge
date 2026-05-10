from pipeline.assets import customers, orders
from pipeline.config import SILVER_DIR, QUARANTINE_DIR

def run():
    SILVER_DIR.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)

    orders.materialize()
    customers.materialize()