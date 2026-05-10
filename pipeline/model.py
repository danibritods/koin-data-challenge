from pipeline.assets import fact_orders, dim_customers, mart_orders_enriched

def run():
    fact_orders.materialize()
    dim_customers.materialize()
    mart_orders_enriched.materialize()