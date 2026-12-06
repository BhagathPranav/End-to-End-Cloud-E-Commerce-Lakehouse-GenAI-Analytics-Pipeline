"""Modern SaaS analytics UI for the E-Commerce Lakehouse & GenAI Assistant."""

from __future__ import annotations

from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

from src.config.settings import Settings, get_settings
from src.genai.assistant import GenAIAssistant
from src.warehouse.duckdb_client import create_duckdb_connection
from src.warehouse.run_reconciliation import run_reconciliation

st.set_page_config(
    page_title="Commerce Lakehouse",
    page_icon="◆",
    layout="wide",
    initial_sidebar_state="expanded",
)

MODERN_CSS = """
<style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500&display=swap');

    html, body, [class*="css"] {
        font-family: 'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    }

    code, pre {
        font-family: 'JetBrains Mono', ui-monospace, SFMono-Regular, monospace !important;
    }

    /* Hide default Streamlit chrome */
    #MainMenu, footer, [data-testid="stDeployButton"], [data-testid="stHeaderActionElements"] {
        display: none !important;
    }

    .stApp {
        background-color: #F8FAFC;
    }

    .block-container {
        padding-top: 1.5rem;
        padding-bottom: 3rem;
        max-width: 1240px;
    }

    h1, h2, h3 {
        letter-spacing: -0.025em;
        color: #0F172A;
        font-weight: 700;
    }

    /* Sidebar container */
    [data-testid="stSidebar"] {
        background-color: #FFFFFF;
        border-right: 1px solid #E2E8F0;
    }

    [data-testid="stSidebar"] > div:first-child {
        padding-top: 1.25rem;
    }

    /* Modern Sidebar Nav Buttons (no radio circles) */
    [data-testid="stSidebar"] .stButton > button {
        width: 100%;
        justify-content: flex-start !important;
        text-align: left !important;
        border-radius: 8px !important;
        padding: 0.55rem 0.85rem !important;
        font-size: 0.875rem !important;
        box-shadow: none !important;
        transition: all 0.15s ease !important;
        margin-bottom: 2px;
    }

    [data-testid="stSidebar"] .stButton > button[kind="secondary"] {
        background-color: transparent !important;
        border: 1px solid transparent !important;
        color: #475569 !important;
        font-weight: 500 !important;
    }

    [data-testid="stSidebar"] .stButton > button[kind="secondary"]:hover {
        background-color: #F1F5F9 !important;
        color: #0F172A !important;
    }

    [data-testid="stSidebar"] .stButton > button[kind="primary"] {
        background-color: #EFF6FF !important;
        border: 1px solid #DBEAFE !important;
        color: #1D4ED8 !important;
        font-weight: 600 !important;
    }

    /* Main area buttons (prompt chips & actions) */
    .main .stButton > button[kind="secondary"] {
        background-color: #FFFFFF;
        border: 1px solid #E2E8F0;
        color: #334155;
        border-radius: 10px;
        font-size: 0.81rem;
        font-weight: 500;
        padding: 0.6rem 0.85rem;
        line-height: 1.35;
        min-height: 54px;
        text-align: left;
        box-shadow: 0 1px 2px rgba(15, 23, 42, 0.03);
        transition: all 0.15s ease;
    }

    .main .stButton > button[kind="secondary"]:hover {
        border-color: #2563EB;
        color: #1D4ED8;
        background-color: #F8FAFF;
        transform: translateY(-1px);
        box-shadow: 0 4px 10px rgba(37, 99, 235, 0.08);
    }

    /* Brand lockup */
    .lk-brand {
        display: flex;
        align-items: center;
        gap: 10px;
        padding: 0 4px 14px 4px;
        margin-bottom: 14px;
        border-bottom: 1px solid #F1F5F9;
    }

    .lk-brand-icon {
        width: 32px;
        height: 32px;
        border-radius: 8px;
        background: linear-gradient(135deg, #2563EB 0%, #4F46E5 100%);
        color: #FFFFFF;
        display: flex;
        align-items: center;
        justify-content: center;
        font-weight: 700;
        font-size: 0.95rem;
        flex-shrink: 0;
    }

    .lk-brand-title {
        font-size: 0.96rem;
        font-weight: 700;
        color: #0F172A;
        line-height: 1.2;
    }

    .lk-brand-sub {
        font-size: 0.72rem;
        color: #64748B;
        margin-top: 2px;
    }

    .lk-nav-label {
        font-size: 0.68rem;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.08em;
        color: #94A3B8;
        padding: 0 8px;
        margin-bottom: 6px;
    }

    /* Sidebar environment card with strict flexbox alignment */
    .lk-env-card {
        background: #F8FAFC;
        border: 1px solid #E2E8F0;
        border-radius: 10px;
        padding: 12px 14px;
        margin-top: 12px;
    }

    .lk-env-title {
        font-size: 0.68rem;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.08em;
        color: #64748B;
        margin-bottom: 10px;
    }

    .lk-env-row {
        display: flex;
        align-items: center;
        justify-content: space-between;
        padding: 5px 0;
        font-size: 0.80rem;
        color: #475569;
    }

    .lk-env-row + .lk-env-row {
        border-top: 1px solid #F1F5F9;
    }

    .lk-pill {
        display: inline-flex;
        align-items: center;
        gap: 5px;
        padding: 2px 9px;
        border-radius: 999px;
        font-size: 0.72rem;
        font-weight: 600;
        background: #FFFFFF;
        color: #0F172A;
        border: 1px solid #E2E8F0;
    }

    .lk-dot {
        width: 6px;
        height: 6px;
        border-radius: 50%;
        background: #10B981;
        display: inline-block;
    }

    /* Modern Top KPI Grid */
    .lk-kpi-grid {
        display: grid;
        grid-template-columns: repeat(4, minmax(0, 1fr));
        gap: 14px;
        margin-bottom: 1.5rem;
    }

    .lk-kpi-card {
        background: #FFFFFF;
        border: 1px solid #E2E8F0;
        border-radius: 12px;
        padding: 16px 18px;
        box-shadow: 0 1px 3px rgba(15, 23, 42, 0.03);
    }

    .lk-kpi-label {
        font-size: 0.72rem;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #64748B;
        margin-bottom: 6px;
    }

    .lk-kpi-value {
        font-size: 1.6rem;
        font-weight: 700;
        color: #0F172A;
        letter-spacing: -0.02em;
        font-variant-numeric: tabular-nums;
        line-height: 1.2;
    }

    .lk-kpi-meta {
        margin-top: 8px;
        font-size: 0.76rem;
        color: #64748B;
        display: flex;
        align-items: center;
        gap: 6px;
    }

    .lk-chip-green {
        background: #ECFDF5;
        color: #047857;
        padding: 1px 7px;
        border-radius: 999px;
        font-weight: 600;
        font-size: 0.72rem;
    }

    .lk-chip-blue {
        background: #EFF6FF;
        color: #1D4ED8;
        padding: 1px 7px;
        border-radius: 999px;
        font-weight: 600;
        font-size: 0.72rem;
    }

    /* Cards & Badges */
    .lk-section-head {
        margin-bottom: 0.9rem;
    }

    .lk-section-title {
        font-size: 1.35rem;
        font-weight: 700;
        color: #0F172A;
        letter-spacing: -0.02em;
        margin: 0;
    }

    .lk-section-sub {
        font-size: 0.875rem;
        color: #64748B;
        margin-top: 3px;
    }

    .lk-answer-card {
        background: #FFFFFF;
        border: 1px solid #E2E8F0;
        border-left: 3px solid #2563EB;
        border-radius: 10px;
        padding: 14px 18px;
        margin: 0.5rem 0 1rem 0;
        box-shadow: 0 1px 2px rgba(15, 23, 42, 0.03);
    }

    .lk-answer-eyebrow {
        font-size: 0.68rem;
        font-weight: 700;
        letter-spacing: 0.08em;
        text-transform: uppercase;
        color: #2563EB;
        margin-bottom: 4px;
    }

    .lk-answer-body {
        font-size: 0.95rem;
        line-height: 1.6;
        color: #1E293B;
        margin: 0;
    }

    .lk-question-bubble {
        display: inline-block;
        background: #F1F5F9;
        color: #0F172A;
        font-weight: 600;
        font-size: 0.90rem;
        padding: 8px 14px;
        border-radius: 10px;
        margin-bottom: 6px;
    }

    .lk-status-banner {
        display: flex;
        align-items: center;
        justify-content: space-between;
        background: #FFFFFF;
        border: 1px solid #E2E8F0;
        border-radius: 10px;
        padding: 12px 16px;
        margin-bottom: 1rem;
    }

    .lk-badge-pass {
        background: #ECFDF5;
        color: #047857;
        border: 1px solid #A7F3D0;
        padding: 3px 10px;
        border-radius: 999px;
        font-size: 0.74rem;
        font-weight: 600;
    }

    .lk-badge-warn {
        background: #FEF2F2;
        color: #B91C1C;
        border: 1px solid #FECACA;
        padding: 3px 10px;
        border-radius: 999px;
        font-size: 0.74rem;
        font-weight: 600;
    }

    @media (max-width: 900px) {
        .lk-kpi-grid {
            grid-template-columns: repeat(2, minmax(0, 1fr));
        }
    }
</style>
"""
st.markdown(MODERN_CSS, unsafe_allow_html=True)


@st.cache_data(ttl=30)
def load_overview_metrics(_settings_key: str) -> dict[str, Any]:
    """Fetch top-level KPI summary metrics from DuckDB."""
    settings = get_settings()
    conn = create_duckdb_connection(settings)
    try:
        orders_row = conn.execute(
            """
            SELECT
                COUNT(DISTINCT order_id) AS total_orders,
                COALESCE(ROUND(SUM(usd_amount), 2), 0) AS total_usd_revenue,
                COALESCE(ROUND(AVG(usd_amount), 2), 0) AS avg_order_value
            FROM fact_orders
            """
        ).fetchone()
        dq_row = conn.execute(
            """
            SELECT
                COALESCE(SUM(passed_rows), 0) AS passed,
                COALESCE(SUM(quarantined_rows), 0) AS quarantined
            FROM dq_audit_log
            WHERE entity = 'orders'
            """
        ).fetchone()
        cust_row = conn.execute(
            """
            SELECT
                COUNT(DISTINCT customer_id) AS unique_customers,
                COUNT(*) - COUNT(DISTINCT customer_id) AS scd2_versions
            FROM dim_customers
            """
        ).fetchone()
    finally:
        conn.close()

    passed = int(dq_row[0] or 0)
    quarantined = int(dq_row[1] or 0)
    total_checked = passed + quarantined
    pass_rate = round((passed / total_checked) * 100, 1) if total_checked > 0 else 100.0

    return {
        "total_orders": int(orders_row[0] or 0),
        "total_usd_revenue": float(orders_row[1] or 0.0),
        "avg_order_value": float(orders_row[2] or 0.0),
        "pass_rate": pass_rate,
        "quarantined": quarantined,
        "unique_customers": int(cust_row[0] or 0),
        "scd2_versions": int(cust_row[1] or 0),
    }


def _render_auto_chart(df: pd.DataFrame) -> None:
    """Render a clean Altair bar or line chart when result shape is chartable."""
    if df.empty or len(df) < 2 or len(df.columns) < 2:
        return

    num_cols = [c for c in df.columns if pd.api.types.is_numeric_dtype(df[c])]
    cat_cols = [c for c in df.columns if c not in num_cols]
    if not num_cols or not cat_cols:
        return

    x_col = cat_cols[0]
    y_col = num_cols[0]
    for c in num_cols:
        if any(k in c.lower() for k in ("revenue", "usd", "amount", "rate", "orders", "count")):
            y_col = c
            break

    is_date = "date" in x_col.lower() or pd.api.types.is_datetime64_any_dtype(df[x_col])
    chart_df = df.head(20).copy()

    base = alt.Chart(chart_df).properties(height=265)
    if is_date:
        chart = base.mark_area(
            line={"color": "#2563EB", "strokeWidth": 2.5},
            color=alt.Gradient(
                gradient="linear",
                stops=[
                    alt.GradientStop(color="rgba(37, 99, 235, 0.25)", offset=0),
                    alt.GradientStop(color="rgba(37, 99, 235, 0.02)", offset=1),
                ],
                x1=1, x2=1, y1=1, y2=0,
            ),
            point={"color": "#2563EB", "filled": True, "size": 55},
        ).encode(
            x=alt.X(f"{x_col}:T", title=None),
            y=alt.Y(f"{y_col}:Q", title=y_col.replace("_", " ").title()),
            tooltip=list(chart_df.columns),
        )
    else:
        chart = base.mark_bar(
            cornerRadiusTopRight=5, cornerRadiusBottomRight=5, color="#2563EB"
        ).encode(
            y=alt.Y(f"{x_col}:N", sort="-x", title=None),
            x=alt.X(f"{y_col}:Q", title=y_col.replace("_", " ").title()),
            tooltip=list(chart_df.columns),
        )

    st.altair_chart(
        chart.configure_axis(
            gridColor="#F1F5F9",
            domainColor="#E2E8F0",
            labelColor="#64748B",
            titleColor="#475569",
            labelFont="Inter",
        ).configure_view(strokeWidth=0),
        use_container_width=True,
    )


def render_ask_data(settings: Settings) -> None:
    """Modern conversational Text-to-SQL workspace."""
    st.markdown(
        """
        <div class="lk-section-head">
            <h2 class="lk-section-title">Ask Data</h2>
            <p class="lk-section-sub">Natural-language analytics over the Gold Star Schema and DQ Audit logs, AST-validated read-only.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    if "chat_history" not in st.session_state:
        st.session_state.chat_history = []

    quick_prompts = [
        "Which loyalty tier generated the most USD revenue?",
        "Show daily revenue and order count in USD",
        "Why were orders quarantined and what is the DQ pass rate?",
        "Which product categories lead in USD sales?",
    ]

    cols = st.columns(len(quick_prompts), gap="small")
    selected_prompt: str | None = None
    for idx, label in enumerate(quick_prompts):
        if cols[idx].button(label, key=f"chip_{idx}", use_container_width=True):
            selected_prompt = label

    typed_prompt = st.chat_input("Ask anything about revenue, customer tiers, products, or data quality...")
    active_question = typed_prompt or selected_prompt

    if active_question:
        assistant = GenAIAssistant(settings=settings)
        with st.spinner("Generating SQL and querying DuckDB..."):
            try:
                res = assistant.ask(
                    active_question.strip(),
                    history=st.session_state.chat_history,
                )
                st.session_state.chat_history.append({
                    "question": res.question,
                    "sql": res.sql,
                    "insight": res.insight,
                    "data": res.data,
                    "provider": res.provider,
                    "error": None,
                })
            except Exception as exc:
                st.session_state.chat_history.append({
                    "question": active_question.strip(),
                    "sql": "",
                    "insight": "",
                    "data": pd.DataFrame(),
                    "provider": settings.llm_provider,
                    "error": str(exc),
                })

    if not st.session_state.chat_history:
        st.markdown(
            """
            <div style="background:#FFFFFF; border:1px dashed #CBD5E1; border-radius:12px; padding:2.2rem; text-align:center; color:#64748B; margin-top:0.75rem;">
                Pick a starter prompt above or ask a custom question below to query your Lakehouse.
            </div>
            """,
            unsafe_allow_html=True,
        )
        return

    for idx, item in enumerate(reversed(st.session_state.chat_history)):
        is_latest = idx == 0
        st.markdown(f'<div class="lk-question-bubble">{item["question"]}</div>', unsafe_allow_html=True)

        if item["error"]:
            st.error(f"Query failed: {item['error']}")
            continue

        st.markdown(
            f"""
            <div class="lk-answer-card">
                <div class="lk-answer-eyebrow">Insight · {item['provider']}</div>
                <p class="lk-answer-body">{item['insight']}</p>
            </div>
            """,
            unsafe_allow_html=True,
        )

        df: pd.DataFrame = item["data"]
        if is_latest:
            if not df.empty:
                c_table, c_chart = st.columns([1.15, 1.0], gap="large")
                with c_table:
                    st.dataframe(df, use_container_width=True, hide_index=True)
                    st.download_button(
                        "Export CSV",
                        data=df.to_csv(index=False).encode("utf-8"),
                        file_name="lakehouse_results.csv",
                        mime="text/csv",
                        key=f"dl_{len(st.session_state.chat_history) - idx}",
                    )
                with c_chart:
                    _render_auto_chart(df)
            else:
                st.caption("No matching rows returned.")

        with st.expander("View generated SQL", expanded=False):
            st.code(item["sql"], language="sql")

        if idx < len(st.session_state.chat_history) - 1:
            st.markdown("<hr style='border:none; border-top:1px solid #E2E8F0; margin:1.25rem 0;'>", unsafe_allow_html=True)

    if st.button("Clear history", type="secondary"):
        st.session_state.chat_history = []
        st.rerun()


def render_business_kpis(settings: Settings) -> None:
    """Executive KPI charts powered by Gold Star Schema."""
    st.markdown(
        """
        <div class="lk-section-head">
            <h2 class="lk-section-title">Business KPIs</h2>
            <p class="lk-section-sub">USD-normalized revenue trends, SCD2 tier attribution, and top-performing catalog items.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    conn = create_duckdb_connection(settings)
    try:
        daily_df = conn.execute(
            """
            WITH daily_rev AS (
                SELECT
                    d.full_date AS order_date,
                    COUNT(DISTINCT f.order_id) AS orders,
                    ROUND(SUM(f.usd_amount), 2) AS daily_usd_revenue,
                    ROUND(AVG(f.usd_amount), 2) AS avg_order_value_usd
                FROM fact_orders f
                JOIN dim_date d ON f.date_key = d.date_key
                GROUP BY d.full_date
            )
            SELECT
                order_date,
                orders,
                daily_usd_revenue,
                avg_order_value_usd,
                ROUND(
                    SUM(daily_usd_revenue) OVER (
                        ORDER BY order_date
                        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
                    ), 2
                ) AS rolling_7d_usd_revenue
            FROM daily_rev
            ORDER BY order_date
            """
        ).fetchdf()

        cohort_df = conn.execute(
            """
            WITH customer_orders AS (
                SELECT
                    f.customer_id,
                    d.full_date AS order_date,
                    MIN(d.full_date) OVER (PARTITION BY f.customer_id) AS cohort_date
                FROM fact_orders f
                JOIN dim_date d ON f.date_key = d.date_key
            )
            SELECT
                cohort_date,
                DATE_DIFF('day', cohort_date, order_date) AS day_offset,
                COUNT(DISTINCT customer_id) AS active_customers
            FROM customer_orders
            GROUP BY cohort_date, day_offset
            ORDER BY cohort_date, day_offset
            """
        ).fetchdf()

        tier_df = conn.execute(
            """
            SELECT
                c.loyalty_tier,
                COUNT(DISTINCT f.order_id) AS total_orders,
                ROUND(SUM(f.usd_amount), 2) AS total_usd_revenue,
                ROUND(AVG(f.usd_amount), 2) AS avg_order_value_usd
            FROM fact_orders f
            JOIN dim_customers c ON f.customer_sk = c.customer_sk
            GROUP BY c.loyalty_tier
            ORDER BY total_usd_revenue DESC
            """
        ).fetchdf()

        prod_df = conn.execute(
            """
            SELECT
                p.product_name,
                p.category,
                SUM(f.quantity) AS units_sold,
                ROUND(SUM(f.usd_amount), 2) AS total_usd_revenue
            FROM fact_orders f
            JOIN dim_products p ON f.product_sk = p.product_sk
            GROUP BY p.product_name, p.category
            ORDER BY total_usd_revenue DESC
            """
        ).fetchdf()

        currency_df = conn.execute(
            """
            SELECT
                original_currency AS currency,
                COUNT(*) AS orders,
                ROUND(SUM(usd_amount), 2) AS usd_revenue
            FROM fact_orders
            GROUP BY original_currency
            ORDER BY usd_revenue DESC
            """
        ).fetchdf()
    finally:
        conn.close()

    if daily_df.empty:
        st.info("No Gold data available yet. Run `make run-backfill` first.")
        return

    col1, col2 = st.columns(2, gap="large")
    with col1:
        st.markdown("**Daily & Rolling 7-Day Revenue (USD)**")
        bars = (
            alt.Chart(daily_df)
            .mark_bar(cornerRadiusTopLeft=5, cornerRadiusTopRight=5, color="#93C5FD")
            .encode(
                x=alt.X("order_date:T", title=None),
                y=alt.Y("daily_usd_revenue:Q", title="USD Revenue"),
                tooltip=[
                    "order_date:T",
                    "orders:Q",
                    "daily_usd_revenue:Q",
                    "rolling_7d_usd_revenue:Q",
                    "avg_order_value_usd:Q",
                ],
            )
        )
        line = (
            alt.Chart(daily_df)
            .mark_line(color="#1D4ED8", strokeWidth=2.5, point=True)
            .encode(
                x=alt.X("order_date:T", title=None),
                y=alt.Y("rolling_7d_usd_revenue:Q", title="USD Revenue"),
            )
        )
        rev_chart = (
            (bars + line)
            .properties(height=265)
            .configure_axis(gridColor="#F1F5F9", domainColor="#E2E8F0", labelColor="#64748B")
            .configure_view(strokeWidth=0)
        )
        st.altair_chart(rev_chart, use_container_width=True)

    with col2:
        st.markdown("**Revenue by Loyalty Tier (At Time of Purchase)**")
        tier_chart = (
            alt.Chart(tier_df)
            .mark_bar(cornerRadiusTopRight=5, cornerRadiusBottomRight=5, color="#4F46E5")
            .encode(
                y=alt.Y("loyalty_tier:N", sort="-x", title=None),
                x=alt.X("total_usd_revenue:Q", title="USD Revenue"),
                tooltip=["loyalty_tier:N", "total_orders:Q", "total_usd_revenue:Q", "avg_order_value_usd:Q"],
            )
            .properties(height=265)
            .configure_axis(gridColor="#F1F5F9", domainColor="#E2E8F0", labelColor="#64748B")
            .configure_view(strokeWidth=0)
        )
        st.altair_chart(tier_chart, use_container_width=True)

    col3, col4 = st.columns([1.45, 1.0], gap="large")
    with col3:
        st.markdown("**Top Products by USD Revenue**")
        st.dataframe(
            prod_df,
            use_container_width=True,
            hide_index=True,
            column_config={
                "product_name": "Product",
                "category": "Category",
                "units_sold": st.column_config.NumberColumn("Units", format="%d"),
                "total_usd_revenue": st.column_config.NumberColumn("Revenue (USD)", format="$%.2f"),
            },
        )
    with col4:
        st.markdown("**Currency Mix**")
        st.dataframe(
            currency_df,
            use_container_width=True,
            hide_index=True,
            column_config={
                "currency": "Currency",
                "orders": st.column_config.NumberColumn("Orders", format="%d"),
                "usd_revenue": st.column_config.NumberColumn("USD Value", format="$%.2f"),
            },
        )

    if not cohort_df.empty:
        st.markdown("**Customer Cohort Retention (Active Customers by Days Since First Purchase)**")
        pivot_cohort = (
            cohort_df.pivot(index="cohort_date", columns="day_offset", values="active_customers")
            .fillna(0)
            .astype(int)
        )
        pivot_cohort.columns = [f"Day +{c}" for c in pivot_cohort.columns]
        pivot_cohort.index.name = "Cohort Date"
        st.dataframe(pivot_cohort.reset_index(), use_container_width=True, hide_index=True)


def render_data_quality(settings: Settings) -> None:
    """Bronze-to-Gold reconciliation and quarantined records view."""
    st.markdown(
        """
        <div class="lk-section-head">
            <h2 class="lk-section-title">Data Quality & Reconciliation</h2>
            <p class="lk-section-sub">Automated row & revenue conservation checks across Bronze, Silver, Quarantine, and Gold.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    try:
        rec_df = run_reconciliation(settings)
    except Exception as exc:
        st.error(f"Unable to run reconciliation: {exc}")
        return

    if rec_df.empty:
        st.info("No batches ingested yet. Run `make run-backfill` first.")
        return

    all_pass = (
        (rec_df["zero_data_loss_status"] == "PASS").all()
        and (rec_df["scd2_integrity_status"] == "PASS").all()
        and (rec_df["referential_integrity_status"] == "PASS").all()
    )
    badge_cls = "lk-badge-pass" if all_pass else "lk-badge-warn"
    badge_txt = "ALL CHECKS PASSING · ZERO DATA LOSS" if all_pass else "RECONCILIATION ISSUE DETECTED"

    st.markdown(
        f"""
        <div class="lk-status-banner">
            <div>
                <div style="font-weight:600; color:#0F172A; font-size:0.92rem;">Lakehouse Integrity Audit</div>
                <div style="color:#64748B; font-size:0.80rem;">Bronze Raw == Silver Valid + Quarantined + Dedup Drops</div>
            </div>
            <span class="{badge_cls}">{badge_txt}</span>
        </div>
        """,
        unsafe_allow_html=True,
    )

    st.dataframe(
        rec_df,
        use_container_width=True,
        hide_index=True,
        column_config={
            "ingest_date": "Batch Date",
            "bronze_raw_rows": st.column_config.NumberColumn("Bronze Raw", format="%d"),
            "dedup_dropped_rows": st.column_config.NumberColumn("Dedup Drops", format="%d"),
            "silver_rows": st.column_config.NumberColumn("Silver Valid", format="%d"),
            "quarantine_rows": st.column_config.NumberColumn("Quarantined", format="%d"),
            "gold_rows": st.column_config.NumberColumn("Gold Orders", format="%d"),
            "silver_original_amount": st.column_config.NumberColumn("Silver Orig Amt", format="%.2f"),
            "gold_original_amount": st.column_config.NumberColumn("Gold Orig Amt", format="%.2f"),
            "gold_usd_amount": st.column_config.NumberColumn("Gold USD", format="$%.2f"),
            "zero_data_loss_status": "Data Loss",
            "scd2_integrity_status": "SCD2",
            "referential_integrity_status": "FKs",
        },
    )

    conn = create_duckdb_connection(settings)
    try:
        audit_df = conn.execute(
            """
            SELECT batch_date, entity, raw_rows, duplicate_rows, passed_rows, quarantined_rows, pass_rate_pct
            FROM dq_audit_log
            ORDER BY batch_date, entity
            """
        ).fetchdf()
        quar_df = conn.execute(
            """
            SELECT ingest_date, order_id, customer_id, quantity, order_amount, currency, quarantine_reason
            FROM quarantine_orders
            ORDER BY ingest_date, order_id
            """
        ).fetchdf()
    finally:
        conn.close()

    c1, c2 = st.columns([1.0, 1.2], gap="large")
    with c1:
        st.markdown("**Audit Log Metrics**")
        st.dataframe(
            audit_df,
            use_container_width=True,
            hide_index=True,
            column_config={
                "batch_date": "Date",
                "entity": "Entity",
                "raw_rows": "Raw",
                "duplicate_rows": "Dups",
                "passed_rows": "Passed",
                "quarantined_rows": "Failed",
                "pass_rate_pct": st.column_config.ProgressColumn(
                    "Pass Rate", format="%.1f%%", min_value=0, max_value=100
                ),
            },
        )
    with c2:
        st.markdown("**Quarantined Orders**")
        if quar_df.empty:
            st.caption("No quarantined records.")
        else:
            st.dataframe(quar_df, use_container_width=True, hide_index=True)


def render_scd2_explorer(settings: Settings) -> None:
    """Interactive SCD Type 2 customer attribute timeline."""
    st.markdown(
        """
        <div class="lk-section-head">
            <h2 class="lk-section-title">Customer History (SCD Type 2)</h2>
            <p class="lk-section-sub">Track historical customer tier, city, and address transitions with effective date ranges.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    conn = create_duckdb_connection(settings)
    try:
        customers_df = conn.execute(
            """
            SELECT
                customer_id,
                full_name,
                loyalty_tier,
                city,
                address,
                country,
                effective_start_date,
                effective_end_date,
                is_current
            FROM dim_customers
            ORDER BY customer_id, effective_start_date
            """
        ).fetchdf()
    finally:
        conn.close()

    if customers_df.empty:
        st.info("No customer dimension data found. Run `make run-backfill` first.")
        return

    version_counts = customers_df.groupby("customer_id")["effective_start_date"].transform("count")
    changed_ids = sorted(customers_df.loc[version_counts > 1, "customer_id"].unique().tolist())

    c_filter, c_select = st.columns([1, 1.5])
    with c_filter:
        show_changed_only = st.toggle("Only customers with history (>1 version)", value=True)
    with c_select:
        pool = changed_ids if (show_changed_only and changed_ids) else sorted(customers_df["customer_id"].unique().tolist())
        selected_id = st.selectbox("Filter by customer (optional)", ["All"] + pool)

    view_df = customers_df.copy()
    if show_changed_only and changed_ids:
        view_df = view_df[view_df["customer_id"].isin(changed_ids)]
    if selected_id != "All":
        view_df = view_df[view_df["customer_id"] == selected_id]

    st.dataframe(
        view_df,
        use_container_width=True,
        hide_index=True,
        column_config={
            "customer_id": "Customer ID",
            "full_name": "Name",
            "loyalty_tier": "Loyalty Tier",
            "city": "City",
            "address": "Address",
            "country": "Country",
            "effective_start_date": "Effective Start",
            "effective_end_date": "Effective End",
            "is_current": st.column_config.CheckboxColumn("Current"),
        },
    )


def main() -> None:
    settings = get_settings()

    if "nav_page" not in st.session_state:
        st.session_state.nav_page = "Ask Data"

    nav_items = [
        ("Ask Data", "Ask Data"),
        ("Business KPIs", "Business KPIs"),
        ("Data Quality", "Data Quality"),
        ("Customer History", "Customer History"),
    ]

    with st.sidebar:
        st.markdown(
            """
            <div class="lk-brand">
                <div class="lk-brand-icon">◆</div>
                <div>
                    <div class="lk-brand-title">Commerce Lakehouse</div>
                    <div class="lk-brand-sub">Medallion · SCD2 · GenAI SQL</div>
                </div>
            </div>
            <div class="lk-nav-label">Workspace</div>
            """,
            unsafe_allow_html=True,
        )

        for key, label in nav_items:
            btn_type = "primary" if st.session_state.nav_page == key else "secondary"
            if st.button(label, key=f"nav_{key}", type=btn_type, use_container_width=True):
                st.session_state.nav_page = key
                st.rerun()

        st.markdown(
            f"""
            <div class="lk-env-card">
                <div class="lk-env-title">System Status</div>
                <div class="lk-env-row">
                    <span>Storage</span>
                    <span class="lk-pill"><span class="lk-dot"></span>{settings.storage_backend}</span>
                </div>
                <div class="lk-env-row">
                    <span>Query Engine</span>
                    <span class="lk-pill">DuckDB</span>
                </div>
                <div class="lk-env-row">
                    <span>Assistant</span>
                    <span class="lk-pill">{settings.llm_provider}</span>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    # Top modern KPI strip
    try:
        m = load_overview_metrics(f"{settings.storage_backend}:{settings.s3_bucket}")
        st.markdown(
            f"""
            <div class="lk-kpi-grid">
                <div class="lk-kpi-card">
                    <div class="lk-kpi-label">Gold Revenue (USD)</div>
                    <div class="lk-kpi-value">${m['total_usd_revenue']:,.2f}</div>
                    <div class="lk-kpi-meta"><span class="lk-chip-blue">AOV ${m['avg_order_value']:,.2f}</span><span>FX normalized</span></div>
                </div>
                <div class="lk-kpi-card">
                    <div class="lk-kpi-label">Valid Orders</div>
                    <div class="lk-kpi-value">{m['total_orders']:,}</div>
                    <div class="lk-kpi-meta"><span class="lk-chip-green">Zero loss</span><span>Gold fact_orders</span></div>
                </div>
                <div class="lk-kpi-card">
                    <div class="lk-kpi-label">DQ Pass Rate</div>
                    <div class="lk-kpi-value">{m['pass_rate']}%</div>
                    <div class="lk-kpi-meta"><span>{m['quarantined']} quarantined rows</span></div>
                </div>
                <div class="lk-kpi-card">
                    <div class="lk-kpi-label">Customers</div>
                    <div class="lk-kpi-value">{m['unique_customers']:,}</div>
                    <div class="lk-kpi-meta"><span class="lk-chip-blue">{m['scd2_versions']} SCD2 updates</span></div>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    except Exception:
        pass

    page = st.session_state.nav_page
    if page == "Ask Data":
        render_ask_data(settings)
    elif page == "Business KPIs":
        render_business_kpis(settings)
    elif page == "Data Quality":
        render_data_quality(settings)
    else:
        render_scd2_explorer(settings)


if __name__ == "__main__":
    main()
