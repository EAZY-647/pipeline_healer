import os

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="Pipeline Healer Dashboard", layout="wide")
st.title("Pipeline Healer Demo Dashboard")
st.caption("Observe pipeline health, incidents, and latest transformed data.")


@st.cache_resource
def get_engine():
    user = os.getenv("POSTGRES_USER", "pipeline_user")
    password = os.getenv("POSTGRES_PASSWORD", "pipeline_pass")
    db_name = os.getenv("POSTGRES_DB", "pipeline_db")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = int(os.getenv("POSTGRES_PORT", "5432"))
    conn = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db_name}"
    return create_engine(conn)


engine = get_engine()

summary_sql = text(
    """
    SELECT
      COUNT(*) FILTER (WHERE status='success') AS success_runs,
      COUNT(*) FILTER (WHERE status='failed') AS failed_runs
    FROM ops.pipeline_runs
    """
)

incidents_sql = text(
    """
    SELECT incident_id, severity, summary, probable_root_cause, generated_at_utc
    FROM ops.incident_reports
    ORDER BY generated_at_utc DESC
    LIMIT 20
    """
)

latest_prices_sql = text(
    """
    SELECT coin_id, symbol, current_price, market_cap, latest_fetched_at
    FROM analytics.fct_latest_coin_prices
    ORDER BY coin_id
    """
)

runs_timeline_sql = text(
    """
    SELECT started_at, status
    FROM ops.pipeline_runs
    ORDER BY started_at DESC
    LIMIT 100
    """
)

col1, col2, col3 = st.columns(3)

try:
    with engine.begin() as conn:
        summary = conn.execute(summary_sql).mappings().first()

    success = int(summary["success_runs"] or 0)
    failed = int(summary["failed_runs"] or 0)
    total = success + failed
    success_rate = (success / total * 100) if total else 0

    col1.metric("Successful Runs", success)
    col2.metric("Failed Runs", failed)
    col3.metric("Success Rate", f"{success_rate:.1f}%")
except Exception as exc:
    if "does not exist" in str(exc):
        st.info("Waiting for the first pipeline run to create the runs table...")
    else:
        st.warning(f"Could not load summary yet: {exc}")

st.subheader("Recent Incidents")
try:
    incidents_df = pd.read_sql(incidents_sql, engine)
    if incidents_df.empty:
        st.info("No incidents recorded yet.")
    else:
        st.dataframe(incidents_df, use_container_width=True)
except Exception as exc:
    if "does not exist" in str(exc):
        st.info("No incidents recorded yet.")
    else:
        st.warning(f"Could not load incidents table yet: {exc}")

st.subheader("Latest Coin Prices (dbt mart)")
try:
    prices_df = pd.read_sql(latest_prices_sql, engine)
    if prices_df.empty:
        st.info("No transformed data available yet.")
    else:
        st.dataframe(prices_df, use_container_width=True)
except Exception as exc:
    if "does not exist" in str(exc):
        st.info("Waiting for the pipeline to transform data...")
    else:
        st.warning(f"Could not load mart table yet: {exc}")

st.subheader("Run Status Timeline")
try:
    timeline_df = pd.read_sql(runs_timeline_sql, engine)
    if timeline_df.empty:
        st.info("No pipeline runs logged yet.")
    else:
        timeline_df["started_at"] = pd.to_datetime(timeline_df["started_at"])
        timeline_df = timeline_df.sort_values("started_at")
        timeline_df["value"] = 1
        fig = px.scatter(
            timeline_df,
            x="started_at",
            y="value",
            color="status",
            title="Pipeline Run Outcomes",
            labels={"value": "run"},
        )
        fig.update_yaxes(showticklabels=False)
        st.plotly_chart(fig, use_container_width=True)
except Exception as exc:
    if "does not exist" in str(exc):
        st.info("Waiting for the first pipeline run to build timeline...")
    else:
        st.warning(f"Could not load timeline yet: {exc}")
