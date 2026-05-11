from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import plotly.graph_objects as go
import polars as pl
import streamlit as st

from pipeline.config import BRONZE_DIR, GOLD_DIR, QUARANTINE_DIR, SILVER_DIR


st.set_page_config(
    page_title="Analytics",
    page_icon="📊",
    layout="wide",
)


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


@st.cache_data(show_spinner=False)
def read_parquet(path: str) -> pl.DataFrame:
    return pl.read_parquet(path)


def load_gold() -> tuple[pl.DataFrame, pl.DataFrame]:
    mart_path = GOLD_DIR / "mart_orders_enriched.parquet"
    buyers_path = GOLD_DIR / "buyer_metrics.parquet"

    missing = [path for path in (mart_path, buyers_path) if not path.exists()]
    if missing:
        st.error(
            "Arquivos Gold necessários não encontrados: "
            + ", ".join(str(path) for path in missing)
        )
        st.info("Execute `uv run python main.py --stage model` antes de abrir o dashboard.")
        st.stop()

    return read_parquet(str(mart_path)), read_parquet(str(buyers_path))


def brl(value: object) -> str:
    if value is None:
        value = 0
    amount = float(value)
    formatted = f"R$ {amount:,.2f}"
    return formatted.replace(",", "X").replace(".", ",").replace("X", ".")


def pct(value: float | int | None) -> str:
    if value is None:
        value = 0
    return f"{float(value) * 100:.1f}%".replace(".", ",")


def as_float(value: object) -> float:
    if value is None:
        return 0.0
    if isinstance(value, Decimal):
        return float(value)
    return float(value)


def to_float_list(values: list[object]) -> list[float]:
    return [as_float(value) for value in values]


def labeled_expr(column: str, mapping: dict[str, str], alias: str | None = None) -> pl.Expr:
    expr = pl.col(column).replace(mapping, default=pl.col(column))
    return expr.alias(alias or column)


def plot_bar(
    df: pl.DataFrame,
    x: str,
    y: str,
    title: str,
    *,
    orientation: str = "v",
    color: str = "#1f77b4",
) -> go.Figure:
    if orientation == "h":
        fig = go.Figure(go.Bar(x=to_float_list(df[y].to_list()), y=df[x].to_list(), orientation="h", marker_color=color))
    else:
        fig = go.Figure(go.Bar(x=df[x].to_list(), y=to_float_list(df[y].to_list()), marker_color=color))
    fig.update_layout(title=title, margin=dict(l=10, r=10, t=50, b=10), height=360)
    return fig


def plot_line(df: pl.DataFrame, x: str, ys: list[tuple[str, str]], title: str) -> go.Figure:
    fig = go.Figure()
    for column, label in ys:
        fig.add_trace(
            go.Scatter(
                x=df[x].to_list(),
                y=to_float_list(df[column].to_list()),
                mode="lines+markers",
                name=label,
            )
        )
    fig.update_layout(title=title, margin=dict(l=10, r=10, t=50, b=10), height=380)
    return fig


def apply_business_filters(mart: pl.DataFrame) -> tuple[pl.DataFrame, dict[str, object]]:
    st.sidebar.header("Filtros de negócio")

    min_date = mart["order_date"].min()
    max_date = mart["order_date"].max()
    selected_period = st.sidebar.date_input(
        "Período do pedido",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
    )

    status_options = sorted(mart["status"].unique().to_list())
    selected_status = st.sidebar.multiselect(
        "Status do pedido",
        options=status_options,
        default=status_options,
        format_func=lambda value: ORDER_STATUS_LABELS.get(value, value),
    )

    payment_options = sorted(mart["payment_method"].unique().to_list())
    selected_payments = st.sidebar.multiselect(
        "Método de pagamento",
        options=payment_options,
        default=payment_options,
        format_func=lambda value: PAYMENT_METHOD_LABELS.get(value, value),
    )

    segment_options = sorted(mart["inferred_customer_segment"].unique().to_list())
    selected_segments = st.sidebar.multiselect(
        "Segmento",
        options=segment_options,
        default=segment_options,
        format_func=lambda value: SEGMENT_LABELS.get(value, value),
    )

    state_options = sorted(mart["customer_state"].unique().to_list())
    selected_states = st.sidebar.multiselect("Estado", options=state_options, default=state_options)

    city_base = mart.filter(pl.col("customer_state").is_in(selected_states)) if selected_states else mart
    city_options = sorted(city_base["customer_city"].unique().to_list())
    selected_cities = st.sidebar.multiselect("Cidade", options=city_options, default=city_options)

    if isinstance(selected_period, tuple) and len(selected_period) == 2:
        start_date, end_date = selected_period
    else:
        start_date, end_date = min_date, max_date

    filtered = mart.filter(
        (pl.col("order_date") >= start_date)
        & (pl.col("order_date") <= end_date)
        & pl.col("status").is_in(selected_status)
        & pl.col("payment_method").is_in(selected_payments)
        & pl.col("inferred_customer_segment").is_in(selected_segments)
        & pl.col("customer_state").is_in(selected_states)
        & pl.col("customer_city").is_in(selected_cities)
    )

    active_filters = {
        "period": (start_date, end_date),
        "status": selected_status,
        "payments": selected_payments,
        "segments": selected_segments,
        "states": selected_states,
        "cities": selected_cities,
    }
    return filtered, active_filters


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

    max_order_date = mart.select(pl.col("order_date").max()).item()
    threshold_date = max_order_date - timedelta(days=30)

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
                (pl.col("first_order_date") - pl.col("customer_created_at"))
                .dt.total_days()
                .alias("days_since_registration_to_first_order"),
                (pl.col("last_order_date") >= threshold_date).alias("is_recent_buyer"),
            ]
        )
        .sort("customer_id")
    )


def metric_card(label: str, value: str, help_text: str | None = None, delta: str | None = None) -> None:
    st.metric(label=label, value=value, delta=delta, help=help_text)


def render_business_tab(mart: pl.DataFrame, buyer_metrics: pl.DataFrame) -> None:
    st.subheader("Negócio")
    st.caption("KPIs e gráficos refletem o recorte atual dos filtros.")

    filtered_mart, _ = apply_business_filters(mart)
    filtered_buyers = build_filtered_buyer_metrics(filtered_mart)

    if filtered_mart.is_empty():
        st.warning("Nenhum pedido encontrado para o recorte selecionado.")
        return

    total_orders = filtered_mart.height
    total_buyers = filtered_buyers.height
    gross_order_value = filtered_mart.select(pl.col("amount").sum()).item() or Decimal("0")
    recognized_revenue = filtered_mart.filter(pl.col("is_revenue_recognized")).select(pl.col("amount").sum()).item() or Decimal("0")
    average_order_value = as_float(gross_order_value) / total_orders if total_orders else 0
    recent_buyers = filtered_buyers.filter(pl.col("is_recent_buyer")).height
    recent_share = recent_buyers / total_buyers if total_buyers else 0

    kpi_cols = st.columns(6)
    with kpi_cols[0]:
        metric_card("Receita Reconhecida", brl(recognized_revenue))
    with kpi_cols[1]:
        metric_card("Valor Bruto de Pedidos", brl(gross_order_value))
    with kpi_cols[2]:
        metric_card("Pedidos", f"{total_orders:,}".replace(",", "."))
    with kpi_cols[3]:
        metric_card("Compradores", f"{total_buyers:,}".replace(",", "."))
    with kpi_cols[4]:
        metric_card("Ticket Médio de Pedidos", brl(average_order_value))
    with kpi_cols[5]:
        metric_card("Compradores Recentes", str(recent_buyers), delta=f"{pct(recent_share)} dos compradores")

    st.divider()

    st.markdown("### Resultado financeiro")
    monthly = (
        filtered_mart.group_by("year_month")
        .agg(
            [
                pl.col("amount").sum().alias("gross_order_value"),
                pl.col("amount").filter(pl.col("is_revenue_recognized")).sum().alias("recognized_revenue"),
                pl.col("amount").mean().alias("average_order_value"),
            ]
        )
        .sort("year_month")
    )
    col1, col2 = st.columns([2, 1])
    with col1:
        st.plotly_chart(
            plot_line(
                monthly,
                "year_month",
                [("recognized_revenue", "Receita Reconhecida"), ("gross_order_value", "Valor Bruto de Pedidos")],
                "Receita Reconhecida vs Valor Bruto por mês",
            ),
            use_container_width=True,
        )
    with col2:
        st.plotly_chart(
            plot_line(monthly, "year_month", [("average_order_value", "Ticket Médio")], "Ticket Médio por mês"),
            use_container_width=True,
        )

    revenue_by_payment = (
        filtered_mart.filter(pl.col("is_revenue_recognized"))
        .group_by("payment_method")
        .agg(pl.col("amount").sum().alias("recognized_revenue"))
        .with_columns(labeled_expr("payment_method", PAYMENT_METHOD_LABELS, "payment_method_label"))
        .sort("recognized_revenue", descending=True)
    )
    st.plotly_chart(
        plot_bar(revenue_by_payment, "payment_method_label", "recognized_revenue", "Receita Reconhecida por método de pagamento"),
        use_container_width=True,
    )

    st.markdown("### Funil / ciclo de pedidos")
    col1, col2 = st.columns(2)
    status_dist = (
        filtered_mart.group_by("status")
        .agg(pl.len().alias("orders"))
        .with_columns(
            [
                labeled_expr("status", ORDER_STATUS_LABELS, "status_label"),
                (pl.col("orders") / pl.col("orders").sum()).alias("share"),
            ]
        )
        .sort("orders", descending=True)
    )
    with col1:
        fig = plot_bar(status_dist, "status_label", "orders", "Pedidos por status")
        fig.update_traces(text=[pct(value) for value in status_dist["share"].to_list()], textposition="outside")
        st.plotly_chart(fig, use_container_width=True)

    status_monthly = (
        filtered_mart.filter(pl.col("status").is_in(["cancelled", "refunded"]))
        .group_by(["year_month", "status"])
        .agg(pl.len().alias("orders"))
        .with_columns(labeled_expr("status", ORDER_STATUS_LABELS, "status_label"))
        .sort("year_month")
    )
    with col2:
        fig = go.Figure()
        for status_label in status_monthly["status_label"].unique().to_list():
            data = status_monthly.filter(pl.col("status_label") == status_label)
            fig.add_trace(go.Bar(x=data["year_month"].to_list(), y=data["orders"].to_list(), name=status_label))
        fig.update_layout(title="Cancelamentos e reembolsos por mês", barmode="group", height=360, margin=dict(l=10, r=10, t=50, b=10))
        st.plotly_chart(fig, use_container_width=True)

    st.markdown("### Comportamento de compradores")
    col1, col2 = st.columns(2)
    orders_per_buyer = (
        filtered_buyers.with_columns(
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
    with col1:
        fig = plot_bar(orders_per_buyer, "order_bucket", "buyers", "Compradores por recorrência")
        fig.update_traces(text=[pct(value) for value in orders_per_buyer["share"].to_list()], textposition="outside")
        st.plotly_chart(fig, use_container_width=True)
    with col2:
        fig = go.Figure(go.Histogram(x=filtered_buyers["days_since_registration_to_first_order"].to_list(), nbinsx=20, marker_color="#2ca02c"))
        fig.update_layout(title="Dias entre cadastro e primeira compra", xaxis_title="Dias", yaxis_title="Compradores", height=360, margin=dict(l=10, r=10, t=50, b=10))
        st.plotly_chart(fig, use_container_width=True)

    st.markdown("### Segmentação")
    col1, col2, col3 = st.columns(3)
    segment = (
        filtered_buyers.group_by("inferred_customer_segment")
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
    with col1:
        st.plotly_chart(plot_bar(segment, "segment_label", "buyers", "Compradores por segmento"), use_container_width=True)
    with col2:
        st.plotly_chart(plot_bar(segment, "segment_label", "recognized_revenue", "Receita por segmento", color="#ff7f0e"), use_container_width=True)
    with col3:
        st.plotly_chart(plot_bar(segment, "segment_label", "average_order_value", "Ticket Médio por segmento", color="#9467bd"), use_container_width=True)

    st.markdown("### Geografia")
    col1, col2 = st.columns(2)
    state_geo = (
        filtered_mart.group_by("customer_state")
        .agg([pl.len().alias("orders"), pl.col("amount").sum().alias("gross_order_value")])
        .sort("gross_order_value", descending=True)
    )
    city_geo = (
        filtered_mart.group_by("customer_city")
        .agg([pl.len().alias("orders"), pl.col("amount").sum().alias("gross_order_value")])
        .sort("gross_order_value", descending=True)
        .head(10)
        .sort("gross_order_value")
    )
    with col1:
        st.plotly_chart(plot_bar(state_geo, "customer_state", "gross_order_value", "Valor Bruto de Pedidos por estado"), use_container_width=True)
    with col2:
        st.plotly_chart(plot_bar(city_geo, "customer_city", "gross_order_value", "Top cidades por Valor Bruto", orientation="h"), use_container_width=True)

    st.markdown("### Aquisição / base")
    col1, col2 = st.columns(2)
    new_customers = (
        filtered_buyers.with_columns(pl.col("customer_created_at").dt.strftime("%Y-%m").alias("created_month"))
        .group_by("created_month")
        .agg(pl.len().alias("buyers"))
        .sort("created_month")
    )
    first_purchases = (
        filtered_buyers.with_columns(pl.col("first_order_date").dt.strftime("%Y-%m").alias("first_order_month"))
        .group_by("first_order_month")
        .agg(pl.len().alias("buyers"))
        .sort("first_order_month")
    )
    with col1:
        st.plotly_chart(plot_bar(new_customers, "created_month", "buyers", "Compradores por mês de cadastro"), use_container_width=True)
    with col2:
        st.plotly_chart(plot_bar(first_purchases, "first_order_month", "buyers", "Primeiras compras por mês"), use_container_width=True)

    with st.expander("Ranking de compradores — identificação pseudonimizada"):
        ranking = (
            filtered_buyers.with_columns((pl.lit("Comprador ") + pl.col("customer_id")).alias("buyer_label"))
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


def read_optional(path: Path) -> pl.DataFrame:
    if not path.exists():
        return pl.DataFrame()
    return read_parquet(str(path))


def quarantine_with_dataset(path: Path, dataset: str) -> pl.DataFrame:
    df = read_optional(path)
    if df.is_empty():
        return df
    return df.with_columns(pl.lit(dataset).alias("dataset"))


def validation_summary() -> pl.DataFrame:
    rows = []
    for dataset in ["orders", "customers"]:
        bronze = read_optional(BRONZE_DIR / f"{dataset}.parquet")
        quarantine_name = "orders_with_anomalies.parquet" if dataset == "orders" else "customers_with_anomalies.parquet"
        quarantine = read_optional(QUARANTINE_DIR / quarantine_name)
        clean_name = "orders.parquet" if dataset == "orders" else "customers_analytics.parquet"
        clean = read_optional(SILVER_DIR / clean_name)

        received = bronze.height
        validated = clean.height
        quarantined = quarantine.height
        discarded_exact_duplicates = max(received - validated - quarantined, 0)
        validation_rate = validated / received if received else 0
        quarantine_rate = quarantined / received if received else 0

        rows.append(
            {
                "dataset": dataset,
                "received": received,
                "validated": validated,
                "quarantined": quarantined,
                "discarded_exact_duplicates": discarded_exact_duplicates,
                "validation_rate": validation_rate,
                "quarantine_rate": quarantine_rate,
            }
        )
    return pl.DataFrame(rows)


def render_quality_tab() -> None:
    st.subheader("Qualidade dos Dados")

    summary = validation_summary()
    total_received = summary["received"].sum()
    total_validated = summary["validated"].sum()
    total_quarantined = summary["quarantined"].sum()
    total_discarded = summary["discarded_exact_duplicates"].sum()

    cols = st.columns(4)
    with cols[0]:
        metric_card("Registros Recebidos", f"{total_received:,}".replace(",", "."))
    with cols[1]:
        metric_card("Registros Validados", f"{total_validated:,}".replace(",", "."), delta=pct(total_validated / total_received if total_received else 0))
    with cols[2]:
        metric_card("Registros Quarentenados", f"{total_quarantined:,}".replace(",", "."), delta=pct(total_quarantined / total_received if total_received else 0))
    with cols[3]:
        metric_card("Duplicatas Exatas Descartadas", f"{total_discarded:,}".replace(",", "."))

    st.markdown("### Taxa de validação por dataset")
    summary_display = summary.with_columns(
        [
            (pl.col("validation_rate") * 100).round(1).alias("validation_rate_pct"),
            (pl.col("quarantine_rate") * 100).round(1).alias("quarantine_rate_pct"),
        ]
    )
    st.dataframe(
        summary_display.rename(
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

    orders_q = quarantine_with_dataset(QUARANTINE_DIR / "orders_with_anomalies.parquet", "orders")
    customers_q = quarantine_with_dataset(QUARANTINE_DIR / "customers_with_anomalies.parquet", "customers")
    quarantine = pl.concat([df for df in [orders_q, customers_q] if not df.is_empty()], how="diagonal") if not (orders_q.is_empty() and customers_q.is_empty()) else pl.DataFrame()

    if quarantine.is_empty():
        st.success("Nenhum registro em quarentena encontrado.")
        return

    st.markdown("### Anomalias detectadas")
    anomaly_counts = (
        quarantine.select(["dataset", "anomalies"])
        .explode("anomalies")
        .group_by(["dataset", "anomalies"])
        .agg(pl.len().alias("records"))
        .sort("records", descending=True)
    )
    col1, col2 = st.columns(2)
    with col1:
        st.plotly_chart(plot_bar(anomaly_counts, "anomalies", "records", "Registros por tipo de anomalia", orientation="h"), use_container_width=True)
    with col2:
        by_dataset = quarantine.group_by("dataset").agg(pl.len().alias("records")).sort("records", descending=True)
        st.plotly_chart(plot_bar(by_dataset, "dataset", "records", "Registros quarentenados por dataset"), use_container_width=True)

    st.markdown("### Revisão interna de quarentena")
    st.warning(
        "Esta tabela simula um dashboard interno com acesso restrito para revisão manual de dados anômalos. "
        "Os dados do teste são fictícios; em produção, campos sensíveis seriam mascarados por padrão e exibidos seletivamente apenas quando necessários para investigar a anomalia."
    )

    anomaly_options = sorted(anomaly_counts["anomalies"].unique().to_list())
    dataset_options = sorted(quarantine["dataset"].unique().to_list())
    selected_datasets = st.multiselect("Dataset", dataset_options, default=dataset_options, key="quality_dataset_filter")
    selected_anomalies = st.multiselect("Anomalia", anomaly_options, default=anomaly_options, key="quality_anomaly_filter")

    filtered_quarantine = quarantine.filter(pl.col("dataset").is_in(selected_datasets))
    if selected_anomalies:
        filtered_quarantine = filtered_quarantine.filter(
            pl.col("anomalies").list.eval(pl.element().is_in(selected_anomalies)).list.any()
        )

    st.dataframe(filtered_quarantine, use_container_width=True, hide_index=True)

    with st.expander("Decisões de tratamento destacadas"):
        st.markdown(
            """
            - **Duplicatas inconsistentes** são enviadas para quarentena em vez de resolvidas com regra ad-hoc.
            - **Valores negativos em `amount`** são tratados como anomalia porque não há evidência suficiente de estorno válido.
            - **Datas inválidas ou ausentes** impedem consumo analítico confiável e são isoladas.
            - **Campos opcionais** como e-mail e telefone não são quarentenados quando a regra de negócio não exige obrigatoriedade.
            """
        )


def main() -> None:
    st.title("Dashboard Analítico")
    st.caption("Visão business-first construída sobre a camada Gold da pipeline.")

    mart, buyer_metrics = load_gold()

    tab_business, tab_quality = st.tabs(["Negócio", "Qualidade dos Dados"])

    with tab_business:
        render_business_tab(mart, buyer_metrics)
    with tab_quality:
        render_quality_tab()



if __name__ == "__main__":
    main()
