from pipeline.assets.gold import fact_orders, dim_customers, mart_orders_enriched, buyer_metrics
from pipeline.config import GOLD_DIR

def run():
    GOLD_DIR.mkdir(parents=True, exist_ok=True)
    fact_orders.materialize()
    dim_customers.materialize()
    mart_orders_enriched.materialize()
    buyer_metrics.materialize()