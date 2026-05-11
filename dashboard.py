from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from html import escape
from pathlib import Path
from typing import Any

import altair as alt
import pandas as pd
import plotly.graph_objects as go
import polars as pl
import streamlit as st

from pipeline.config import BRONZE_DIR, GOLD_DIR, QUARANTINE_DIR, SILVER_DIR


# -----------------------------------------------------------------------------
# Page configuration and domain labels
# -----------------------------------------------------------------------------

st.set_page_config(page_title="Analytics", page_icon="📊", layout="wide")

ORDER_STATUS_LABELS = {
    "paid": "Pago",
    "cancelled": "Cancelado",
    "refunded": "Reembolsado",
}

PAYMENT_METHOD_LABELS = {
    "credit_card": "Cartão de crédito",
    "debit_card": "Cartão de débito",
    "pix": "Pix",
    "boleto": "Boleto",
}

SEGMENT_LABELS = {
    "corporate": "Corporativo",
    "personal": "Pessoa física",
    "unknown": "Indefinido",
}

COLORS = {
    "background": "#FFFFFF",
    "surface": "#F7F8F8",
    "text_primary": "#1B2022",
    "text_secondary": "#6F7B78",
    "brand_primary": "#66800B",
    "border": "#E9ECEC",
}

# Pastel, low-saturation chart palette. Green remains the identity color;
# supporting colors stay close enough to avoid a rainbow dashboard.
CHART_COLORS = [
    COLORS["brand_primary"],  # flexoki green
    "#587e89",  # blue gray
    "#af714e",  # clay
    "#718b6a",  # sage
]

STATUS_COLORS = {
    "Pago": COLORS["brand_primary"],
    "Cancelado": "#af714e",
    "Reembolsado": "#587e89",
}

ANOMALY_COLUMNS = {
    "orders": {
        "missing_order_id": ["order_id"],
        "missing_customer_id": ["customer_id"],
        "missing_amount": ["amount", "amount_clean"],
        "invalid_date": ["order_date", "order_date_clean"],
        "negative_amount": ["amount", "amount_clean"],
        "invalid_status": ["status"],
        "invalid_payment_method": ["payment_method"],
    },
    "customers": {
        "missing_customer_id": ["customer_id"],
        "missing_cpf_hash": ["cpf_hash"],
        "duplicate_cpf_hash": ["cpf_hash"],
        "missing_name": ["name", "first_name"],
        "invalid_date": ["created_at", "created_at_clean"],
        "invalid_status": ["status"],
    },
}

DUPLICATE_KEYS = {
    "orders": "order_id",
    "customers": "customer_id",
}

HIGHLIGHT_ANOMALY = "background-color: #FFE8E5; color: #7F1D1D; border: 1px solid #E6B0A8;"
HIGHLIGHT_CONFLICT = "background-color: #FFF4CC; color: #5F4700; border: 1px solid #E6D3A3;"


@dataclass(frozen=True)
class BusinessFilters:
    start_date: Any
    end_date: Any
    statuses: list[str]
    payment_methods: list[str]
    segments: list[str]
    states: list[str]
    cities: list[str]


@dataclass(frozen=True)
class BusinessKpis:
    recognized_revenue: Decimal | int | float
    gross_order_value: Decimal | int | float
    total_orders: int
    total_buyers: int
    average_order_value: float
    recent_buyers: int
    recent_share: float


# -----------------------------------------------------------------------------
# Styling
# -----------------------------------------------------------------------------


def apply_design_system() -> None:
    """Small CSS layer for the few elements Streamlit's theme cannot express."""
    st.markdown(
        f"""
        <style>
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');

        html, body, [class*="css"] {{
            font-family: 'Inter', sans-serif;
            color: {COLORS["text_primary"]};
        }}

        h1, h2, h3 {{ letter-spacing: -0.02em; }}

        .metric-card {{
            min-height: 118px;
            display: flex;
            flex-direction: column;
            justify-content: space-between;
            gap: 10px;
            padding: 18px;
            background: {COLORS["surface"]};
            border: 1px solid {COLORS["border"]};
            border-radius: 18px;
            box-shadow: 0 8px 24px rgba(27, 32, 34, 0.04);
        }}

        .metric-label {{
            color: {COLORS["text_secondary"]};
            font-size: 0.82rem;
            line-height: 1.2;
            font-weight: 600;
        }}

        .metric-value {{
            color: {COLORS["text_primary"]};
            font-size: clamp(1.25rem, 1.75vw, 1.85rem);
            line-height: 1.08;
            font-weight: 750;
            letter-spacing: -0.04em;
            overflow-wrap: anywhere;
        }}

        .metric-caption {{
            color: {COLORS["text_secondary"]};
            font-size: 0.78rem;
            line-height: 1.2;
            font-weight: 500;
        }}

        div[data-baseweb="tag"],
        span[data-baseweb="tag"] {{
            color: {COLORS["brand_primary"]} !important;
            background-color: #F1F3E6 !important;
            border-color: #DDE2C1 !important;
        }}

        .notice {{
            padding: 0.9rem 1rem;
            margin: 0.6rem 0 1rem;
            border-radius: 16px;
            border: 1px solid;
            font-size: 0.95rem;
            line-height: 1.45;
        }}

        .notice-info {{
            color: #1B2022;
            background: linear-gradient(135deg, #F2FAF8 0%, #EAF6F3 100%);
            border-color: #BFE3DD;
        }}

        .notice-warning {{
            color: #1B2022;
            background: linear-gradient(135deg, #FFF8E8 0%, #F8F0D8 100%);
            border-color: #E6D3A3;
        }}
        </style>
        """,
        unsafe_allow_html=True,
    )


# -----------------------------------------------------------------------------
# Data loading
# -----------------------------------------------------------------------------


@st.cache_data(show_spinner=False)
def read_parquet(path: str) -> pl.DataFrame:
    return pl.read_parquet(path)


def read_optional(path: Path) -> pl.DataFrame:
    return read_parquet(str(path)) if path.exists() else pl.DataFrame()


def load_gold() -> tuple[pl.DataFrame, pl.DataFrame]:
    mart_path = GOLD_DIR / "mart_orders_enriched.parquet"
    buyers_path = GOLD_DIR / "buyer_metrics.parquet"
    missing = [path for path in (mart_path, buyers_path) if not path.exists()]

    if missing:
        st.error("Arquivos Gold necessários não encontrados: " + ", ".join(str(path) for path in missing))
        notice("Execute `uv run python main.py --stage model` antes de abrir o dashboard.")
        st.stop()

    return read_parquet(str(mart_path)), read_parquet(str(buyers_path))


# -----------------------------------------------------------------------------
# Formatting and chart primitives
# -----------------------------------------------------------------------------


def as_float(value: object) -> float:
    if value is None:
        return 0.0
    if isinstance(value, Decimal):
        return float(value)
    return float(value)


def brl(value: object) -> str:
    amount = as_float(value)
    formatted = f"R$ {amount:,.2f}"
    return formatted.replace(",", "X").replace(".", ",").replace("X", ".")


def pct(value: float | int | None) -> str:
    return f"{float(value or 0) * 100:.1f}%".replace(".", ",")


def integer(value: int) -> str:
    return f"{value:,}".replace(",", ".")


def to_float_list(values: list[object]) -> list[float]:
    return [as_float(value) for value in values]


def labeled_expr(column: str, mapping: dict[str, str], alias: str | None = None) -> pl.Expr:
    return pl.col(column).replace(mapping, default=pl.col(column)).alias(alias or column)


def metric_card(label: str, value: str, caption: str | None = None, help_text: str | None = None) -> None:
    title = f' title="{escape(help_text)}"' if help_text else ""
    caption_html = f'<div class="metric-caption">{escape(caption)}</div>' if caption else '<div class="metric-caption">&nbsp;</div>'
    st.markdown(
        f"""
        <div class="metric-card"{title}>
            <div class="metric-label">{escape(label)}</div>
            <div class="metric-value">{escape(value)}</div>
            {caption_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


def notice(message: str, *, kind: str = "info") -> None:
    st.markdown(
        f'<div class="notice notice-{escape(kind)}">{escape(message)}</div>',
        unsafe_allow_html=True,
    )


def chart_source(df: pl.DataFrame, columns: list[str]) -> pd.DataFrame:
    source = df.select(columns).to_pandas()
    for column in columns:
        if column in source.columns and source[column].dtype == object:
            source[column] = source[column].map(lambda value: float(value) if isinstance(value, Decimal) else value)
    return source


def pill_bar_chart(
    df: pl.DataFrame,
    x: str,
    y: str,
    title: str,
    *,
    orientation: str = "v",
    color: str | list[str] | None = None,
    text: str | None = None,
    integer_axis: bool = False,
) -> alt.Chart:
    columns = [x, y] + ([text] if text else [])
    source = chart_source(df, columns)

    if isinstance(color, list):
        source["_color"] = color
        color_encoding = alt.Color("_color:N", scale=None, legend=None)
    else:
        color_encoding = alt.value(color or COLORS["brand_primary"])

    value_axis = alt.Axis(grid=True, format="d") if integer_axis else alt.Axis(grid=True)

    bar = alt.Chart(source).mark_bar(cornerRadius=16, opacity=0.92).encode(color=color_encoding)
    if orientation == "h":
        bar = bar.encode(
            x=alt.X(f"{y}:Q", title=None, axis=value_axis),
            y=alt.Y(f"{x}:N", title=None, sort=None, axis=alt.Axis(labelLimit=220)),
            tooltip=[alt.Tooltip(f"{x}:N"), alt.Tooltip(f"{y}:Q")],
        )
        label = None
        if text:
            label = alt.Chart(source).mark_text(align="left", dx=6, color=COLORS["text_secondary"], font="Inter").encode(
                x=alt.X(f"{y}:Q"), y=alt.Y(f"{x}:N", sort=None), text=alt.Text(f"{text}:N")
            )
    else:
        bar = bar.encode(
            x=alt.X(f"{x}:N", title=None, sort=None, axis=alt.Axis(labelAngle=0, labelLimit=120)),
            y=alt.Y(f"{y}:Q", title=None, axis=value_axis),
            tooltip=[alt.Tooltip(f"{x}:N"), alt.Tooltip(f"{y}:Q")],
        )
        label = None
        if text:
            label = alt.Chart(source).mark_text(dy=-8, color=COLORS["text_secondary"], font="Inter").encode(
                x=alt.X(f"{x}:N", sort=None), y=alt.Y(f"{y}:Q"), text=alt.Text(f"{text}:N")
            )

    chart = bar if label is None else bar + label
    return (
        chart.properties(title=title, height=320)
        .configure_title(font="Inter", fontSize=18, color=COLORS["text_primary"], anchor="start")
        .configure_axis(
            labelFont="Inter",
            titleFont="Inter",
            labelColor=COLORS["text_secondary"],
            titleColor=COLORS["text_secondary"],
            gridColor=COLORS["border"],
            domain=False,
            tickColor=COLORS["border"],
        )
        .configure_view(strokeOpacity=0)
    )


def configure_altair(chart: alt.Chart | alt.LayerChart, title: str, height: int = 320) -> alt.Chart | alt.LayerChart:
    return (
        chart.properties(title=title, height=height)
        .configure_title(font="Inter", fontSize=18, color=COLORS["text_primary"], anchor="start")
        .configure_axis(
            labelFont="Inter",
            titleFont="Inter",
            labelColor=COLORS["text_secondary"],
            titleColor=COLORS["text_secondary"],
            gridColor=COLORS["border"],
            domain=False,
            tickColor=COLORS["border"],
        )
        .configure_legend(labelFont="Inter", titleFont="Inter", labelColor=COLORS["text_secondary"], orient="top", title=None)
        .configure_view(strokeOpacity=0)
    )


def line_y_scale(values: pd.Series) -> alt.Scale:
    min_value = float(values.min())
    max_value = float(values.max())
    if min_value >= 0 and max_value > 0:
        padding = (max_value - min_value) * 0.08 or max_value * 0.08
        return alt.Scale(domain=[max(0, min_value - padding), max_value + padding], zero=False)
    return alt.Scale(zero=False)


def line_chart(df: pl.DataFrame, x: str, ys: list[tuple[str, str]], title: str) -> alt.Chart:
    source = chart_source(df, [x, *[column for column, _ in ys]]).melt(id_vars=x, var_name="metric", value_name="value")
    labels = {column: label for column, label in ys}
    source["metric_label"] = source["metric"].map(labels)
    chart = (
        alt.Chart(source)
        .mark_line(point=alt.OverlayMarkDef(size=70, filled=True), strokeWidth=3, interpolate="monotone")
        .encode(
            x=alt.X(f"{x}:N", title=None, sort=None, axis=alt.Axis(labelAngle=0)),
            y=alt.Y("value:Q", title=None, axis=alt.Axis(grid=True), scale=line_y_scale(source["value"])),
            color=alt.Color(
                "metric_label:N",
                scale=alt.Scale(domain=[label for _, label in ys], range=CHART_COLORS[: len(ys)]),
                legend=alt.Legend(orient="top", title=None),
            ),
            tooltip=[alt.Tooltip(f"{x}:N"), alt.Tooltip("metric_label:N", title="Métrica"), alt.Tooltip("value:Q", title="Valor")],
        )
    )
    return configure_altair(chart, title, height=360)


def render_line_chart(*args: Any, **kwargs: Any) -> None:
    st.altair_chart(line_chart(*args, **kwargs), use_container_width=True)


def grouped_pill_bar_chart(
    df: pl.DataFrame,
    x: str,
    group: str,
    y: str,
    title: str,
    *,
    color_map: dict[str, str],
) -> alt.Chart:
    source = chart_source(df, [x, group, y])
    return (
        alt.Chart(source)
        .mark_bar(cornerRadius=12, opacity=0.92)
        .encode(
            x=alt.X(f"{x}:N", title=None, sort=None, axis=alt.Axis(labelAngle=0, labelLimit=120)),
            xOffset=alt.XOffset(f"{group}:N"),
            y=alt.Y(f"{y}:Q", title=None, axis=alt.Axis(grid=True)),
            color=alt.Color(
                f"{group}:N",
                scale=alt.Scale(domain=list(color_map.keys()), range=list(color_map.values())),
                legend=alt.Legend(orient="top", title=None),
            ),
            tooltip=[alt.Tooltip(f"{x}:N"), alt.Tooltip(f"{group}:N"), alt.Tooltip(f"{y}:Q")],
        )
        .properties(title=title, height=320)
        .configure_title(font="Inter", fontSize=18, color=COLORS["text_primary"], anchor="start")
        .configure_axis(
            labelFont="Inter",
            titleFont="Inter",
            labelColor=COLORS["text_secondary"],
            titleColor=COLORS["text_secondary"],
            gridColor=COLORS["border"],
            domain=False,
            tickColor=COLORS["border"],
        )
        .configure_legend(labelFont="Inter", titleFont="Inter", labelColor=COLORS["text_secondary"])
        .configure_view(strokeOpacity=0)
    )


def histogram_chart(df: pl.DataFrame, column: str, title: str, *, bins: int = 20) -> alt.Chart:
    source = chart_source(df, [column])
    return (
        alt.Chart(source)
        .mark_bar(cornerRadius=12, opacity=0.92, color=COLORS["brand_primary"])
        .encode(
            x=alt.X(f"{column}:Q", bin=alt.Bin(maxbins=bins), title="Dias", axis=alt.Axis(grid=False)),
            y=alt.Y("count():Q", title="Compradores", axis=alt.Axis(grid=True)),
            tooltip=[alt.Tooltip(f"{column}:Q", bin=True, title="Dias"), alt.Tooltip("count():Q", title="Compradores")],
        )
        .properties(title=title, height=320)
        .configure_title(font="Inter", fontSize=18, color=COLORS["text_primary"], anchor="start")
        .configure_axis(
            labelFont="Inter",
            titleFont="Inter",
            labelColor=COLORS["text_secondary"],
            titleColor=COLORS["text_secondary"],
            gridColor=COLORS["border"],
            domain=False,
            tickColor=COLORS["border"],
        )
        .configure_view(strokeOpacity=0)
    )


def render_pill_bar(*args: Any, **kwargs: Any) -> None:
    st.altair_chart(pill_bar_chart(*args, **kwargs), use_container_width=True)


def render_grouped_pill_bar(*args: Any, **kwargs: Any) -> None:
    st.altair_chart(grouped_pill_bar_chart(*args, **kwargs), use_container_width=True)


def render_histogram(*args: Any, **kwargs: Any) -> None:
    st.altair_chart(histogram_chart(*args, **kwargs), use_container_width=True)


# -----------------------------------------------------------------------------
# Business data transformations
# -----------------------------------------------------------------------------


def render_business_filters(mart: pl.DataFrame) -> BusinessFilters:
    st.sidebar.header("Filtros de negócio")

    min_date = mart["order_date"].min()
    max_date = mart["order_date"].max()
    selected_period = st.sidebar.date_input("Período do pedido", value=(min_date, max_date), min_value=min_date, max_value=max_date)

    statuses = sorted(mart["status"].unique().to_list())
    selected_statuses = st.sidebar.multiselect(
        "Status do pedido",
        options=statuses,
        default=statuses,
        format_func=lambda value: ORDER_STATUS_LABELS.get(value, value),
    )

    payment_methods = sorted(mart["payment_method"].unique().to_list())
    selected_payment_methods = st.sidebar.multiselect(
        "Método de pagamento",
        options=payment_methods,
        default=payment_methods,
        format_func=lambda value: PAYMENT_METHOD_LABELS.get(value, value),
    )

    segments = sorted(mart["inferred_customer_segment"].unique().to_list())
    selected_segments = st.sidebar.multiselect(
        "Segmento",
        options=segments,
        default=segments,
        format_func=lambda value: SEGMENT_LABELS.get(value, value),
    )

    states = sorted(mart["customer_state"].unique().to_list())
    selected_states = st.sidebar.multiselect("Estado", options=states, default=states)

    city_base = mart.filter(pl.col("customer_state").is_in(selected_states)) if selected_states else mart
    cities = sorted(city_base["customer_city"].unique().to_list())
    selected_cities = st.sidebar.multiselect("Cidade", options=cities, default=cities)

    if isinstance(selected_period, tuple) and len(selected_period) == 2:
        start_date, end_date = selected_period
    else:
        start_date, end_date = min_date, max_date

    return BusinessFilters(
        start_date=start_date,
        end_date=end_date,
        statuses=selected_statuses,
        payment_methods=selected_payment_methods,
        segments=selected_segments,
        states=selected_states,
        cities=selected_cities,
    )


def apply_business_filters(mart: pl.DataFrame, filters: BusinessFilters) -> pl.DataFrame:
    return mart.filter(
        (pl.col("order_date") >= filters.start_date)
        & (pl.col("order_date") <= filters.end_date)
        & pl.col("status").is_in(filters.statuses)
        & pl.col("payment_method").is_in(filters.payment_methods)
        & pl.col("inferred_customer_segment").is_in(filters.segments)
        & pl.col("customer_state").is_in(filters.states)
        & pl.col("customer_city").is_in(filters.cities)
    )


def build_filtered_buyer_metrics(mart: pl.DataFrame) -> pl.DataFrame:
    if mart.is_empty():
        return pl.DataFrame(
            schema={
                "customer_id": pl.String,
                "customer_first_name": pl.String,
                "customer_city": pl.String,
                "customer_state": pl.String,
                "customer_status": pl.String,
                "customer_created_at": pl.Date,
                "inferred_customer_segment": pl.String,
                "total_orders": pl.Int64,
                "first_order_date": pl.Date,
                "last_order_date": pl.Date,
                "gross_order_value": pl.Decimal(18, 2),
                "recognized_revenue": pl.Decimal(18, 2),
                "average_order_value": pl.Decimal(18, 2),
                "days_since_registration_to_first_order": pl.Int64,
                "is_recent_buyer": pl.Boolean,
            }
        )

    threshold_date = mart.select(pl.col("order_date").max()).item() - timedelta(days=30)

    return (
        mart.group_by(
            [
                "customer_id",
                "customer_first_name",
                "customer_city",
                "customer_state",
                "customer_status",
                "customer_created_at",
                "inferred_customer_segment",
            ]
        )
        .agg(
            [
                pl.len().alias("total_orders"),
                pl.col("order_date").min().alias("first_order_date"),
                pl.col("order_date").max().alias("last_order_date"),
                pl.col("amount").sum().alias("gross_order_value"),
                pl.col("amount").filter(pl.col("is_revenue_recognized")).sum().alias("recognized_revenue"),
                pl.col("amount").mean().cast(pl.Decimal(18, 2)).alias("average_order_value"),
            ]
        )
        .with_columns(
            [
                (pl.col("first_order_date") - pl.col("customer_created_at")).dt.total_days().alias("days_since_registration_to_first_order"),
                (pl.col("last_order_date") >= threshold_date).alias("is_recent_buyer"),
            ]
        )
        .sort("customer_id")
    )


def calculate_business_kpis(mart: pl.DataFrame, buyers: pl.DataFrame) -> BusinessKpis:
    total_orders = mart.height
    total_buyers = buyers.height
    gross_order_value = mart.select(pl.col("amount").sum()).item() or Decimal("0")
    recognized_revenue = mart.filter(pl.col("is_revenue_recognized")).select(pl.col("amount").sum()).item() or Decimal("0")
    recent_buyers = buyers.filter(pl.col("is_recent_buyer")).height

    return BusinessKpis(
        recognized_revenue=recognized_revenue,
        gross_order_value=gross_order_value,
        total_orders=total_orders,
        total_buyers=total_buyers,
        average_order_value=as_float(gross_order_value) / total_orders if total_orders else 0,
        recent_buyers=recent_buyers,
        recent_share=recent_buyers / total_buyers if total_buyers else 0,
    )


# -----------------------------------------------------------------------------
# Business tab sections
# -----------------------------------------------------------------------------


def render_business_kpis(kpis: BusinessKpis) -> None:
    columns = st.columns(6)
    with columns[0]:
        metric_card("Receita Reconhecida", brl(kpis.recognized_revenue))
    with columns[1]:
        metric_card("Valor Bruto de Pedidos", brl(kpis.gross_order_value))
    with columns[2]:
        metric_card("Pedidos", integer(kpis.total_orders))
    with columns[3]:
        metric_card("Compradores", integer(kpis.total_buyers))
    with columns[4]:
        metric_card("Ticket Médio de Pedidos", brl(kpis.average_order_value))
    with columns[5]:
        metric_card("Compradores Recentes", integer(kpis.recent_buyers), caption=f"{pct(kpis.recent_share)} dos compradores")


def render_financial_results(mart: pl.DataFrame) -> None:
    st.markdown("### Resultado financeiro")

    monthly = (
        mart.group_by("year_month")
        .agg(
            [
                pl.col("amount").sum().alias("gross_order_value"),
                pl.col("amount").filter(pl.col("is_revenue_recognized")).sum().alias("recognized_revenue"),
                pl.col("amount").mean().alias("average_order_value"),
            ]
        )
        .sort("year_month")
    )

    left, right = st.columns([2, 1])
    with left:
        render_line_chart(
            monthly,
            "year_month",
            [("recognized_revenue", "Receita Reconhecida"), ("gross_order_value", "Valor Bruto de Pedidos")],
            "Receita Reconhecida vs Valor Bruto por mês",
        )
    with right:
        render_line_chart(monthly, "year_month", [("average_order_value", "Ticket Médio")], "Ticket Médio por mês")

    revenue_by_payment = (
        mart.filter(pl.col("is_revenue_recognized"))
        .group_by("payment_method")
        .agg(pl.col("amount").sum().alias("recognized_revenue"))
        .with_columns(labeled_expr("payment_method", PAYMENT_METHOD_LABELS, "payment_method_label"))
        .sort("recognized_revenue", descending=True)
    )
    render_pill_bar(revenue_by_payment, "payment_method_label", "recognized_revenue", "Receita Reconhecida por método de pagamento")


def render_order_lifecycle(mart: pl.DataFrame) -> None:
    st.markdown("### Funil / ciclo de pedidos")
    left, right = st.columns(2)

    status_distribution = (
        mart.group_by("status")
        .agg(pl.len().alias("orders"))
        .with_columns(
            [
                labeled_expr("status", ORDER_STATUS_LABELS, "status_label"),
                (pl.col("orders") / pl.col("orders").sum()).alias("share"),
            ]
        )
        .sort("orders", descending=True)
    )

    with left:
        status_colors = [STATUS_COLORS.get(label, COLORS["brand_primary"]) for label in status_distribution["status_label"].to_list()]
        status_distribution = status_distribution.with_columns(pl.Series("share_label", [pct(value) for value in status_distribution["share"].to_list()]))
        render_pill_bar(status_distribution, "status_label", "orders", "Pedidos por status", color=status_colors, text="share_label")

    lifecycle_by_month = (
        mart.filter(pl.col("status").is_in(["cancelled", "refunded"]))
        .group_by(["year_month", "status"])
        .agg(pl.len().alias("orders"))
        .with_columns(labeled_expr("status", ORDER_STATUS_LABELS, "status_label"))
        .sort("year_month")
    )

    with right:
        render_grouped_pill_bar(
            lifecycle_by_month,
            "year_month",
            "status_label",
            "orders",
            "Cancelamentos e reembolsos por mês",
            color_map=STATUS_COLORS,
        )


def render_buyer_behavior(buyers: pl.DataFrame) -> None:
    st.markdown("### Comportamento de compradores")
    left, right = st.columns(2)

    recurrence = (
        buyers.with_columns(
            pl.when(pl.col("total_orders") >= 3)
            .then(pl.lit("3+ pedidos"))
            .when(pl.col("total_orders") == 2)
            .then(pl.lit("2 pedidos"))
            .otherwise(pl.lit("1 pedido"))
            .alias("order_bucket")
        )
        .group_by("order_bucket")
        .agg(pl.len().alias("buyers"))
        .with_columns((pl.col("buyers") / pl.col("buyers").sum()).alias("share"))
        .sort("order_bucket")
    )

    with left:
        recurrence = recurrence.with_columns(pl.Series("share_label", [pct(value) for value in recurrence["share"].to_list()]))
        render_pill_bar(recurrence, "order_bucket", "buyers", "Compradores por recorrência", text="share_label")

    with right:
        render_histogram(buyers, "days_since_registration_to_first_order", "Dias entre cadastro e primeira compra")


def render_segmentation(buyers: pl.DataFrame) -> None:
    st.markdown("### Segmentação")

    segment = (
        buyers.group_by("inferred_customer_segment")
        .agg(
            [
                pl.len().alias("buyers"),
                pl.col("recognized_revenue").sum().alias("recognized_revenue"),
                pl.col("gross_order_value").sum().alias("gross_order_value"),
                pl.col("total_orders").sum().alias("orders"),
            ]
        )
        .with_columns(
            [
                labeled_expr("inferred_customer_segment", SEGMENT_LABELS, "segment_label"),
                (pl.col("gross_order_value") / pl.col("orders")).alias("average_order_value"),
            ]
        )
        .sort("buyers", descending=True)
    )

    col1, col2, col3 = st.columns(3)
    with col1:
        render_pill_bar(segment, "segment_label", "buyers", "Compradores por segmento", color="#587e89")
    with col2:
        render_pill_bar(segment, "segment_label", "recognized_revenue", "Receita por segmento", color=COLORS["brand_primary"])
    with col3:
        render_pill_bar(segment, "segment_label", "average_order_value", "Ticket Médio por segmento", color="#af714e")


def render_geography(mart: pl.DataFrame) -> None:
    st.markdown("### Geografia")
    left, right = st.columns(2)

    state_geo = (
        mart.group_by("customer_state")
        .agg([pl.len().alias("orders"), pl.col("amount").sum().alias("gross_order_value")])
        .sort("gross_order_value", descending=True)
    )
    city_geo = (
        mart.group_by("customer_city")
        .agg([pl.len().alias("orders"), pl.col("amount").sum().alias("gross_order_value")])
        .sort("gross_order_value", descending=True)
        .head(10)
        .sort("gross_order_value")
    )

    with left:
        render_pill_bar(state_geo, "customer_state", "gross_order_value", "Valor Bruto de Pedidos por estado")
    with right:
        render_pill_bar(city_geo, "customer_city", "gross_order_value", "Top cidades por Valor Bruto", orientation="h")


def render_acquisition(buyers: pl.DataFrame) -> None:
    st.markdown("### Aquisição / base")
    left, right = st.columns(2)

    buyers_by_registration_month = (
        buyers.with_columns(pl.col("customer_created_at").dt.strftime("%Y-%m").alias("created_month"))
        .group_by("created_month")
        .agg(pl.len().alias("buyers"))
        .sort("created_month")
    )
    buyers_by_first_purchase_month = (
        buyers.with_columns(pl.col("first_order_date").dt.strftime("%Y-%m").alias("first_order_month"))
        .group_by("first_order_month")
        .agg(pl.len().alias("buyers"))
        .sort("first_order_month")
    )

    with left:
        render_pill_bar(buyers_by_registration_month, "created_month", "buyers", "Compradores por mês de cadastro")
    with right:
        render_pill_bar(buyers_by_first_purchase_month, "first_order_month", "buyers", "Primeiras compras por mês")


def render_buyer_ranking(buyers: pl.DataFrame) -> None:
    with st.expander("Ranking de compradores — identificação pseudonimizada"):
        ranking = (
            buyers.with_columns((pl.lit("Comprador ") + pl.col("customer_id")).alias("buyer_label"))
            .select(
                [
                    "buyer_label",
                    "total_orders",
                    "gross_order_value",
                    "recognized_revenue",
                    "last_order_date",
                    "is_recent_buyer",
                ]
            )
            .sort(["recognized_revenue", "gross_order_value"], descending=True)
            .head(15)
        )
        st.dataframe(ranking, use_container_width=True, hide_index=True)


def render_business_tab(mart: pl.DataFrame) -> None:
    st.subheader("Negócio")
    st.caption("KPIs e gráficos refletem o recorte atual dos filtros.")

    filters = render_business_filters(mart)
    filtered_mart = apply_business_filters(mart, filters)
    filtered_buyers = build_filtered_buyer_metrics(filtered_mart)

    if filtered_mart.is_empty():
        notice("Nenhum pedido encontrado para o recorte selecionado.", kind="warning")
        return

    render_business_kpis(calculate_business_kpis(filtered_mart, filtered_buyers))
    st.divider()

    render_financial_results(filtered_mart)
    render_order_lifecycle(filtered_mart)
    render_buyer_behavior(filtered_buyers)
    render_segmentation(filtered_buyers)
    render_geography(filtered_mart)
    render_acquisition(filtered_buyers)
    render_buyer_ranking(filtered_buyers)


# -----------------------------------------------------------------------------
# Data quality tab
# -----------------------------------------------------------------------------


def validation_summary() -> pl.DataFrame:
    rows = []
    for dataset in ["orders", "customers"]:
        bronze = read_optional(BRONZE_DIR / f"{dataset}.parquet")
        quarantine_name = "orders_with_anomalies.parquet" if dataset == "orders" else "customers_with_anomalies.parquet"
        clean_name = "orders.parquet" if dataset == "orders" else "customers_analytics.parquet"
        quarantine = read_optional(QUARANTINE_DIR / quarantine_name)
        clean = read_optional(SILVER_DIR / clean_name)

        received = bronze.height
        validated = clean.height
        quarantined = quarantine.height
        discarded_exact_duplicates = max(received - validated - quarantined, 0)

        rows.append(
            {
                "dataset": dataset,
                "received": received,
                "validated": validated,
                "quarantined": quarantined,
                "discarded_exact_duplicates": discarded_exact_duplicates,
                "validation_rate": validated / received if received else 0,
                "quarantine_rate": quarantined / received if received else 0,
            }
        )
    return pl.DataFrame(rows)


def quarantine_with_dataset(path: Path, dataset: str) -> pl.DataFrame:
    df = read_optional(path)
    return df if df.is_empty() else df.with_columns(pl.lit(dataset).alias("dataset"))


def render_quality_kpis(summary: pl.DataFrame) -> None:
    total_received = summary["received"].sum()
    total_validated = summary["validated"].sum()
    total_quarantined = summary["quarantined"].sum()
    total_discarded = summary["discarded_exact_duplicates"].sum()

    columns = st.columns(4)
    with columns[0]:
        metric_card("Registros Recebidos", integer(total_received))
    with columns[1]:
        metric_card("Registros Validados", integer(total_validated), caption=f"{pct(total_validated / total_received if total_received else 0)} dos recebidos")
    with columns[2]:
        metric_card("Registros Quarentenados", integer(total_quarantined), caption=f"{pct(total_quarantined / total_received if total_received else 0)} dos recebidos")
    with columns[3]:
        metric_card("Duplicatas Exatas Descartadas", integer(total_discarded))


def render_validation_table(summary: pl.DataFrame) -> None:
    st.markdown("### Taxa de validação por dataset")
    display = summary.with_columns(
        [
            (pl.col("validation_rate") * 100).round(1).alias("validation_rate_pct"),
            (pl.col("quarantine_rate") * 100).round(1).alias("quarantine_rate_pct"),
        ]
    )
    st.dataframe(
        display.rename(
            {
                "dataset": "Dataset",
                "received": "Recebidos",
                "validated": "Validados",
                "quarantined": "Quarentenados",
                "discarded_exact_duplicates": "Duplicatas exatas descartadas",
                "validation_rate_pct": "Taxa de validação (%)",
                "quarantine_rate_pct": "Taxa de quarentena (%)",
            }
        ).select(
            [
                "Dataset",
                "Recebidos",
                "Validados",
                "Quarentenados",
                "Duplicatas exatas descartadas",
                "Taxa de validação (%)",
                "Taxa de quarentena (%)",
            ]
        ),
        use_container_width=True,
        hide_index=True,
    )


def load_quarantine() -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    orders = quarantine_with_dataset(QUARANTINE_DIR / "orders_with_anomalies.parquet", "orders")
    customers = quarantine_with_dataset(QUARANTINE_DIR / "customers_with_anomalies.parquet", "customers")
    if orders.is_empty() and customers.is_empty():
        return orders, customers, pl.DataFrame()
    combined = pl.concat([df for df in [orders, customers] if not df.is_empty()], how="diagonal")
    return orders, customers, combined


def render_anomaly_charts(quarantine: pl.DataFrame) -> pl.DataFrame:
    st.markdown("### Anomalias detectadas")
    anomaly_counts = (
        quarantine.select(["dataset", "anomalies"])
        .explode("anomalies")
        .group_by(["dataset", "anomalies"])
        .agg(pl.len().alias("records"))
        .sort("records", descending=True)
    )

    left, right = st.columns(2)
    with left:
        render_pill_bar(
            anomaly_counts,
            "anomalies",
            "records",
            "Registros por tipo de anomalia",
            orientation="h",
            color="#af714e",
            integer_axis=True,
        )
    with right:
        by_dataset = quarantine.group_by("dataset").agg(pl.len().alias("records")).sort("records", descending=True)
        _, chart_col = st.columns([1, 2])
        with chart_col:
            render_pill_bar(by_dataset, "dataset", "records", "Registros quarentenados por dataset", color="#587e89", integer_axis=True)

    return anomaly_counts


def filter_quarantine_by_anomaly(df: pl.DataFrame, selected_anomalies: list[str]) -> pl.DataFrame:
    if df.is_empty() or not selected_anomalies:
        return df
    return df.filter(pl.col("anomalies").list.eval(pl.element().is_in(selected_anomalies)).list.any())


def normalize_anomalies(value: object) -> list[str]:
    if value is None:
        return []
    if isinstance(value, list | tuple | set):
        return [str(item) for item in value]
    if hasattr(value, "tolist"):
        return [str(item) for item in value.tolist()]
    return [str(value)]


def format_anomalies_for_display(value: object) -> str:
    return ", ".join(normalize_anomalies(value))


def columns_with_conflicting_values(group: pd.DataFrame, key_column: str) -> set[str]:
    ignored = {key_column, "anomalies", "is_anomaly", "dataset", "_source_file", "_ingested_at"}
    conflicts = set()
    for column in group.columns:
        if column in ignored:
            continue
        normalized = group[column].map(lambda value: repr(value))
        if normalized.nunique(dropna=False) > 1:
            conflicts.add(column)
    return conflicts


def styled_quarantine_table(df: pl.DataFrame, dataset: str) -> pd.io.formats.style.Styler:
    table = df.to_pandas()
    anomaly_column = table["anomalies"].apply(normalize_anomalies)
    key_column = DUPLICATE_KEYS[dataset]

    conflict_cells: set[tuple[int, str]] = set()
    if key_column in table.columns:
        duplicate_rows = table[anomaly_column.apply(lambda items: "inconsistent_duplicate" in items)]
        for _, group in duplicate_rows.groupby(key_column, dropna=False):
            if len(group) < 2:
                continue
            for column in columns_with_conflicting_values(group, key_column):
                conflict_cells.update((index, column) for index in group.index)

    anomaly_cells: set[tuple[int, str]] = set()
    for index, anomalies in anomaly_column.items():
        for anomaly in anomalies:
            for column in ANOMALY_COLUMNS[dataset].get(anomaly, []):
                if column in table.columns:
                    anomaly_cells.add((index, column))

    anomaly_column_cells: dict[int, str] = {}
    red_anomalies = {
        "invalid_date",
        "negative_amount",
        "missing_order_id",
        "missing_customer_id",
        "missing_amount",
        "missing_cpf_hash",
        "missing_name",
    }
    for index, anomalies in anomaly_column.items():
        if any(anomaly in red_anomalies for anomaly in anomalies):
            anomaly_column_cells[index] = HIGHLIGHT_ANOMALY
        if "inconsistent_duplicate" in anomalies:
            anomaly_column_cells[index] = HIGHLIGHT_CONFLICT

    display = table.copy()
    display["anomalies"] = display["anomalies"].apply(format_anomalies_for_display)
    if "is_anomaly" in display.columns:
        display = display.drop(columns=["is_anomaly"])

    def highlight(_: pd.DataFrame) -> pd.DataFrame:
        styles = pd.DataFrame("", index=display.index, columns=display.columns)
        for row, column in conflict_cells:
            if column in styles.columns:
                styles.loc[row, column] = HIGHLIGHT_CONFLICT
        for row, style in anomaly_column_cells.items():
            if "anomalies" in styles.columns:
                styles.loc[row, "anomalies"] = style
        for row, column in anomaly_cells:
            if column in styles.columns:
                styles.loc[row, column] = HIGHLIGHT_ANOMALY
        return styles

    return display.style.apply(highlight, axis=None)


def render_quarantine_review(orders: pl.DataFrame, customers: pl.DataFrame, anomaly_counts: pl.DataFrame) -> None:
    st.markdown("### Revisão interna de quarentena")
    notice(
        "Esta tabela simula um dashboard interno com acesso restrito para revisão manual de dados anômalos. "
        "Os dados do teste são fictícios; em produção, campos sensíveis seriam mascarados por padrão e exibidos seletivamente apenas quando necessários para investigar a anomalia.",
        kind="warning",
    )

    anomaly_options = sorted(anomaly_counts["anomalies"].unique().to_list())
    selected_anomalies = st.multiselect("Anomalia", anomaly_options, default=anomaly_options, key="quality_anomaly_filter")

    filtered_orders = filter_quarantine_by_anomaly(orders.drop("dataset") if "dataset" in orders.columns else orders, selected_anomalies)
    filtered_customers = filter_quarantine_by_anomaly(customers.drop("dataset") if "dataset" in customers.columns else customers, selected_anomalies)
    if not filtered_orders.is_empty() and "order_id" in filtered_orders.columns:
        filtered_orders = filtered_orders.sort("order_id")
    if not filtered_customers.is_empty() and "customer_id" in filtered_customers.columns:
        filtered_customers = filtered_customers.sort("customer_id")

    st.caption("Células em vermelho indicam campos associados diretamente à anomalia; células em amarelo indicam valores conflitantes em duplicatas inconsistentes.")

    st.markdown("#### Pedidos em quarentena")
    if filtered_orders.is_empty():
        notice("Nenhum pedido em quarentena para o filtro selecionado.")
    else:
        st.dataframe(styled_quarantine_table(filtered_orders, "orders"), use_container_width=True, hide_index=True)

    st.markdown("#### Clientes em quarentena")
    if filtered_customers.is_empty():
        notice("Nenhum cliente em quarentena para o filtro selecionado.")
    else:
        st.dataframe(styled_quarantine_table(filtered_customers, "customers"), use_container_width=True, hide_index=True)


def gold_mart_anomalies() -> pl.DataFrame:
    return read_optional(QUARANTINE_DIR / "mart_orders_anomalies.parquet")


def styled_gold_mart_anomalies(df: pl.DataFrame) -> pd.io.formats.style.Styler:
    table = df.to_pandas()
    if "anomalies" in table.columns:
        table["anomalies"] = table["anomalies"].apply(format_anomalies_for_display)

    if "is_anomaly" in table.columns:
        table = table.drop(columns=["is_anomaly"])

    highlighted = {"order_id", "customer_id", "order_date", "created_at", "anomalies"}
    return table.style.apply(
        lambda _: pd.DataFrame(
            [[HIGHLIGHT_ANOMALY if column in highlighted else "" for column in table.columns] for _ in table.index],
            index=table.index,
            columns=table.columns,
        ),
        axis=None,
    )


def render_gold_anomaly_review() -> None:
    anomalies = gold_mart_anomalies()
    if anomalies.is_empty():
        return

    st.markdown("### Anomalias derivadas na Gold")
    notice(
        "Estas anomalias aparecem após o enriquecimento do mart, quando datas de pedido são comparadas com a data de cadastro do cliente.",
        kind="warning",
    )

    if "order_id" in anomalies.columns:
        anomalies = anomalies.sort("order_id")
    st.dataframe(styled_gold_mart_anomalies(anomalies), use_container_width=True, hide_index=True)


def render_treatment_notes() -> None:
    with st.expander("Decisões de tratamento destacadas"):
        st.markdown(
            """
            - **Duplicatas inconsistentes** são enviadas para quarentena em vez de resolvidas com regra ad-hoc.
            - **Valores negativos em `amount`** são tratados como anomalia porque não há evidência suficiente de estorno válido.
            - **Datas inválidas ou ausentes** impedem consumo analítico confiável e são isoladas.
            - **Campos opcionais** como e-mail e telefone não são quarentenados quando a regra de negócio não exige obrigatoriedade.
            """
        )


def render_quality_tab() -> None:
    st.subheader("Qualidade dos Dados")

    summary = validation_summary()
    render_quality_kpis(summary)
    render_validation_table(summary)

    orders_q, customers_q, quarantine = load_quarantine()
    if quarantine.is_empty():
        st.success("Nenhum registro em quarentena encontrado.")
        return

    anomaly_counts = render_anomaly_charts(quarantine)
    render_quarantine_review(orders_q, customers_q, anomaly_counts)
    render_gold_anomaly_review()
    render_treatment_notes()


# -----------------------------------------------------------------------------
# Privacy and lineage tab
# -----------------------------------------------------------------------------


def render_lineage_flow() -> None:
    st.markdown("### Fluxo de dados")

    fig = go.Figure(
        data=[
            go.Sankey(
                arrangement="snap",
                textfont={"color": COLORS["text_primary"], "size": 14, "family": "Inter, sans-serif"},
                node={
                    "pad": 26,
                    "thickness": 20,
                    "line": {"color": COLORS["border"], "width": 1},
                    "label": ["CSV bruto", "Bronze", "Silver", "Gold", "Dashboard", "Anomalias Silver", "Anomalias Gold", "Quarentena"],
                    "color": ["#F2F4F3", "#DDEFE7", "#CFE8DF", "#BFE3DD", "#8FD996", "#FFF4CC", "#F6E1D7", "#F0E6D2"],
                },
                link={
                    "source": [0, 1, 2, 2, 3, 3, 5, 6],
                    "target": [1, 2, 3, 5, 4, 6, 7, 7],
                    "value": [2, 2, 2, 1, 2, 1, 1, 1],
                    "color": [
                        "rgba(102,128,11,0.12)",
                        "rgba(102,128,11,0.16)",
                        "rgba(88,126,137,0.22)",
                        "rgba(175,113,78,0.24)",
                        "rgba(102,128,11,0.24)",
                        "rgba(175,113,78,0.20)",
                        "rgba(175,113,78,0.28)",
                        "rgba(175,113,78,0.24)",
                    ],
                },
            )
        ]
    )
    fig.update_layout(
        title={"text": "Linhagem da pipeline", "font": {"size": 18, "color": COLORS["text_primary"]}},
        height=320,
        margin=dict(l=10, r=10, t=48, b=10),
        paper_bgcolor=COLORS["background"],
        font={"family": "Inter, sans-serif", "size": 13, "color": COLORS["text_primary"]},
    )
    st.plotly_chart(fig, use_container_width=True)

    layers = pl.DataFrame(
        [
            {
                "Camada": "Bronze",
                "Papel": "Preservar entrada bruta em Parquet com linhagem de ingestão.",
                "Arquivos principais": "customers.parquet, orders.parquet",
            },
            {
                "Camada": "Silver",
                "Papel": "Limpar, padronizar, validar e separar registros anômalos.",
                "Arquivos principais": "orders.parquet, customers_operational.parquet, customers_analytics.parquet",
            },
            {
                "Camada": "Anomalias Silver",
                "Papel": "Detectar problemas linha-a-linha ou duplicatas inconsistentes durante validação Silver.",
                "Arquivos principais": "orders_with_anomalies.parquet, customers_with_anomalies.parquet",
            },
            {
                "Camada": "Gold",
                "Papel": "Publicar modelos prontos para consumo analítico.",
                "Arquivos principais": "fact_orders, dim_customers, mart_orders_enriched, buyer_metrics",
            },
            {
                "Camada": "Anomalias Gold",
                "Papel": "Evidenciar inconsistências derivadas que só aparecem após modelagem analítica.",
                "Arquivos principais": "Verificações sobre buyer_metrics",
            },
            {
                "Camada": "Quarentena",
                "Papel": "Centralizar anomalias Silver e Gold para revisão manual.",
                "Arquivos principais": "orders_with_anomalies, customers_with_anomalies, mart_orders_anomalies",
            },
        ]
    )
    st.dataframe(layers, use_container_width=True, hide_index=True)


def render_projection_split() -> None:
    st.markdown("### Separação de projeções de clientes")
    left, right = st.columns(2)

    with left:
        metric_card("Projeção operacional", "PII completa", caption="Uso restrito para necessidades operacionais e legais")
        st.markdown(
            """
            Mantém campos como nome completo, CPF hash, e-mail e telefone.
            Essa projeção existe para cenários em que a identificação do cliente é necessária.
            """
        )

    with right:
        metric_card("Projeção analítica", "Dados minimizados", caption="Base usada pela Gold e pelo dashboard")
        st.markdown(
            """
            Remove ou reduz dados pessoais antes do consumo analítico.
            A camada Gold consome essa projeção para evitar exposição desnecessária.
            """
        )


def privacy_treatments() -> pl.DataFrame:
    return pl.DataFrame(
        [
            {"Campo original": "name", "Tratamento": "Reduzido", "Saída analítica": "first_name", "Motivo": "Permite análises leves sem expor nome completo."},
            {"Campo original": "cpf_hash", "Tratamento": "Removido", "Saída analítica": "—", "Motivo": "Identificador sensível sem utilidade direta para BI."},
            {"Campo original": "email", "Tratamento": "Reduzido", "Saída analítica": "email_domain", "Motivo": "Permite inferir segmento sem expor endereço completo."},
            {"Campo original": "phone", "Tratamento": "Reduzido", "Saída analítica": "phone_ddd", "Motivo": "Preserva sinal geográfico amplo sem expor telefone completo."},
            {"Campo original": "address", "Tratamento": "Removido", "Saída analítica": "—", "Motivo": "Endereço completo não é necessário para as análises propostas."},
            {"Campo original": "city, state", "Tratamento": "Mantido", "Saída analítica": "city, state", "Motivo": "Apoiam análise geográfica com granularidade adequada ao dashboard."},
        ]
    )


def render_privacy_treatment_table() -> None:
    st.markdown("### Tratamento de campos sensíveis")
    treatments = privacy_treatments()

    counts = treatments.group_by("Tratamento").agg(pl.len().alias("Campos")).sort("Tratamento")
    colors = {"Reduzido": "#587e89", "Removido": "#af714e", "Mantido": "#718b6a"}
    counts = counts.with_columns(pl.col("Campos").cast(pl.String).alias("Campos_label"))
    render_pill_bar(
        counts,
        "Tratamento",
        "Campos",
        "Resumo de minimização de dados",
        color=[colors.get(item, COLORS["brand_primary"]) for item in counts["Tratamento"].to_list()],
        text="Campos_label",
    )

    st.dataframe(treatments, use_container_width=True, hide_index=True)


def render_gold_exposure() -> None:
    st.markdown("### O que a camada Gold expõe")

    col1, col2, col3 = st.columns(3)
    with col1:
        metric_card("Identificação", "Técnica", caption="customer_id e order_id")
    with col2:
        metric_card("PII direta", "Removida", caption="CPF, nome/e-mail/telefone completos")
    with col3:
        metric_card("Uso analítico", "Mantido", caption="geografia, segmento e métricas")

    col1, col2 = st.columns(2)
    with col1:
        st.markdown(
            """
            **Exposto para análise**
            - Identificadores técnicos (`customer_id`, `order_id`)
            - Primeiro nome
            - Domínio de e-mail
            - DDD do telefone
            - Cidade e estado
            - Métricas financeiras e comportamentais
            - Segmento inferido
            """
        )

    with col2:
        st.markdown(
            """
            **Não exposto na Gold analítica**
            - CPF hash
            - Nome completo
            - E-mail completo
            - Telefone completo
            - Endereço completo
            - Metadados técnicos de linhagem
            """
        )

    notice(
        "Os metadados de linhagem são úteis em Bronze/Silver para rastreabilidade e reprocessamento, mas são removidos da Gold para manter os modelos de consumo mais limpos."
    )


def render_production_note() -> None:
    st.markdown("### Como isso evoluiria em produção")
    notice(
        "Neste projeto, a separação entre projeção operacional e analítica é materializada em arquivos distintos. "
        "Em produção, a mesma intenção poderia ser implementada com controle de acesso por coluna, políticas de masking, auditoria de acesso e catálogo de dados.",
        kind="warning",
    )


def render_privacy_tab() -> None:
    st.subheader("Privacidade & Linhagem")
    st.caption("De onde o dado veio, como foi tratado e por que a camada analítica expõe apenas o necessário.")

    render_lineage_flow()
    render_projection_split()
    render_privacy_treatment_table()
    render_gold_exposure()
    render_production_note()


# -----------------------------------------------------------------------------
# App shell
# -----------------------------------------------------------------------------


def render_navigation() -> str:
    return st.segmented_control(
        "Seção",
        ["Negócio", "Qualidade dos Dados", "Privacidade & Linhagem"],
        default="Negócio",
        label_visibility="collapsed",
    )


def main() -> None:
    apply_design_system()

    st.title("Dashboard Analítico")
    st.caption("Visão business-first construída sobre a camada Gold da pipeline.")

    mart, _buyer_metrics = load_gold()
    page = render_navigation()

    if page == "Negócio":
        render_business_tab(mart)
    elif page == "Qualidade dos Dados":
        render_quality_tab()
    else:
        render_privacy_tab()


if __name__ == "__main__":
    main()
