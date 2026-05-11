import pandera.polars as pa
import pandera as pan
import polars as pl


class SilverOrdersSchema(pa.DataFrameModel):
    order_id: str = pan.Field(nullable=False)
    customer_id: str = pan.Field(nullable=False)
    order_date: pl.Date = pan.Field(nullable=False)
    amount: "pl.Decimal(precision=18, scale=2)" = pan.Field(nullable=False)  # type: ignore
    payment_method: str = pan.Field(nullable=False, isin=["debit_card", "credit_card", "pix", "boleto"])
    status: str = pan.Field(nullable=False, isin=["paid", "refunded", "cancelled"])

    class Config:
        strict = False  


class SilverCustomersAnalyticsSchema(pa.DataFrameModel):
    customer_id: str = pan.Field(nullable=False)
    first_name: str = pan.Field(nullable=False)
    city: str = pan.Field(nullable=False)
    state: str = pan.Field(nullable=False)
    status: str = pan.Field(nullable=False, isin=["active", "inactive", "blocked"])

    class Config:
        strict = False


class SilverCustomersOperationalSchema(pa.DataFrameModel):
    customer_id: str = pan.Field(nullable=False)
    cpf_hash: str = pan.Field(nullable=False)
    name: str = pan.Field(nullable=False)
    city: str = pan.Field(nullable=False)
    state: str = pan.Field(nullable=False)
    status: str = pan.Field(nullable=False, isin=["active", "inactive", "blocked"])

    class Config:
        strict = False


class GoldFactOrdersSchema(pa.DataFrameModel):
    order_id: str = pan.Field(nullable=False)
    customer_id: str = pan.Field(nullable=False)
    order_date: pl.Date = pan.Field(nullable=False)
    amount: "pl.Decimal(precision=18, scale=2)" = pan.Field(nullable=False)  # type: ignore
    payment_method: str = pan.Field(nullable=False, isin=["debit_card", "credit_card", "pix", "boleto"])
    status: str = pan.Field(nullable=False, isin=["paid", "refunded", "cancelled"])
    year_month: str = pan.Field(nullable=False, str_matches=r"^\d{4}-\d{2}$")

    class Config:
        strict = True


class GoldDimCustomersSchema(pa.DataFrameModel):
    customer_id: str = pan.Field(nullable=False)
    first_name: str = pan.Field(nullable=False)
    email_domain: str = pan.Field(nullable=False)
    phone_ddd: str = pan.Field(nullable=False)
    city: str = pan.Field(nullable=False)
    state: str = pan.Field(nullable=False)
    created_at: pl.Date = pan.Field(nullable=False)
    status: str = pan.Field(nullable=False, isin=["active", "inactive", "blocked"])
    inferred_customer_segment: str = pan.Field(nullable=False, isin=["corporate", "personal", "unknown"])

    class Config:
        strict = True


class GoldMartOrdersEnrichedSchema(pa.DataFrameModel):
    order_id: str = pan.Field(nullable=False)
    customer_id: str = pan.Field(nullable=False)
    order_date: pl.Date = pan.Field(nullable=False)
    amount: "pl.Decimal(precision=18, scale=2)" = pan.Field(nullable=False)  # type: ignore
    payment_method: str = pan.Field(nullable=False, isin=["debit_card", "credit_card", "pix", "boleto"])
    status: str = pan.Field(nullable=False, isin=["paid", "refunded", "cancelled"])
    year_month: str = pan.Field(nullable=False, str_matches=r"^\d{4}-\d{2}$")
    
    customer_first_name: str = pan.Field(nullable=False)
    customer_email_domain: str = pan.Field(nullable=False)
    customer_phone_ddd: str = pan.Field(nullable=False)
    customer_city: str = pan.Field(nullable=False)
    customer_state: str = pan.Field(nullable=False)
    customer_created_at: pl.Date = pan.Field(nullable=False)
    customer_status: str = pan.Field(nullable=False, isin=["active", "inactive", "blocked"])
    inferred_customer_segment: str = pan.Field(nullable=False, isin=["corporate", "personal", "unknown"])

    is_first_order: bool = pan.Field(nullable=False)
    days_since_registration_at_order: int = pan.Field(nullable=False)
    is_revenue_recognized: bool = pan.Field(nullable=False)

    class Config:
        strict = True


class GoldBuyerMetricsSchema(pa.DataFrameModel):
    customer_id: str = pan.Field(nullable=False)
    customer_first_name: str = pan.Field(nullable=False)
    customer_city: str = pan.Field(nullable=False)
    customer_state: str = pan.Field(nullable=False)
    customer_status: str = pan.Field(nullable=False, isin=["active", "inactive", "blocked"])
    customer_created_at: pl.Date = pan.Field(nullable=False)
    inferred_customer_segment: str = pan.Field(nullable=False, isin=["corporate", "personal", "unknown"])
    
    total_orders: int = pan.Field(nullable=False, ge=1)
    first_order_date: pl.Date = pan.Field(nullable=False)
    last_order_date: pl.Date = pan.Field(nullable=False)
    gross_order_value: "pl.Decimal(precision=18, scale=2)" = pan.Field(nullable=False) # type: ignore
    recognized_revenue: "pl.Decimal(precision=18, scale=2)" = pan.Field(nullable=False) # type: ignore
    average_order_value: "pl.Decimal(precision=18, scale=2)" = pan.Field(nullable=False) # type: ignore
    days_since_registration_to_first_order: int = pan.Field(nullable=False)
    is_recent_buyer: bool = pan.Field(nullable=False)

    class Config:
        strict = True

