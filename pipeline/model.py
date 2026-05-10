from pipeline.assets import fact_orders, dim_customers

def run():
    fact_orders.materialize()
    dim_customers.materialize()