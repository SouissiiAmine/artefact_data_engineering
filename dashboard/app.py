"""BI exposure layer: reads the gold Delta tables from the object store and queries them in SQL (DuckDB)."""
from __future__ import annotations

import os

import altair as alt
import duckdb
import streamlit as st
from deltalake import DeltaTable

GOLD_BUCKET = os.environ.get("GOLD_BUCKET", "gold")
STORAGE_OPTIONS = {
    "AWS_ENDPOINT_URL": os.environ.get("S3_ENDPOINT_URL", "http://minio:9000"),
    "AWS_ACCESS_KEY_ID": os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
    "AWS_SECRET_ACCESS_KEY": os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin123"),
    "AWS_REGION": os.environ.get("AWS_REGION", "us-east-1"),
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}
TABLES = ["daily_kpis", "pickup_zone_kpis", "hourly_demand", "payment_type_kpis", "data_quality_results"]
WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

st.set_page_config(page_title="Chicago Taxi Trips", page_icon="🚕", layout="wide")


@st.cache_resource(ttl=60)
def load_gold() -> tuple[duckdb.DuckDBPyConnection, list[str]]:
    """Load every available gold table into DuckDB. Returns the connection and the missing tables."""
    con = duckdb.connect()
    missing = []
    for name in TABLES:
        try:
            snapshot = DeltaTable(f"s3://{GOLD_BUCKET}/{name}", storage_options=STORAGE_OPTIONS).to_pyarrow_table()
            # Gold tables are small: copy them into DuckDB so that every cursor (one per query) sees them.
            con.register("snapshot", snapshot)
            con.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM snapshot")
            con.unregister("snapshot")
        except Exception:  # noqa: BLE001 - the table does not exist until the pipeline has run
            missing.append(name)
    return con, missing


def sql(con: duckdb.DuckDBPyConnection, query: str, params: list | None = None):
    return con.cursor().execute(query, params or []).df()


con, missing = load_gold()
st.title("🚕 Chicago Taxi Trips")
st.caption("Gold layer of the datalake (Delta tables on MinIO), queried with DuckDB.")

if "daily_kpis" in missing:
    st.info("The gold tables are not there yet. The pipeline is probably still running: check Airflow, then refresh.")
    st.stop()

bounds = sql(con, "SELECT min(trip_date) AS lo, max(trip_date) AS hi FROM daily_kpis").iloc[0]
lo, hi = bounds["lo"].date(), bounds["hi"].date()
picked = st.sidebar.date_input("Period", value=(lo, hi), min_value=lo, max_value=hi)
start, end = picked if isinstance(picked, tuple) and len(picked) == 2 else (lo, hi)
st.sidebar.caption("The period filter applies to the daily indicators. Zones and payments are monthly tables.")

daily = sql(con, "SELECT * FROM daily_kpis WHERE trip_date BETWEEN ? AND ? ORDER BY trip_date", [start, end])
total_trips = int(daily["trips"].sum())
total_revenue = float(daily["total_revenue"].sum())
avg_duration = float((daily["avg_trip_duration_min"] * daily["trips"]).sum() / max(total_trips, 1))

k1, k2, k3, k4 = st.columns(4)
k1.metric("Trips", f"{total_trips:,}")
k2.metric("Revenue", f"${total_revenue:,.0f}")
k3.metric("Average ticket", f"${total_revenue / max(total_trips, 1):,.2f}")
k4.metric("Average trip duration", f"{avg_duration:.1f} min")

tab_revenue, tab_zones, tab_demand, tab_payments, tab_quality, tab_sql = st.tabs(
    ["Daily revenue", "Top pickup zones", "Demand by hour", "Payments", "Data quality", "SQL"]
)

with tab_revenue:
    st.subheader("Revenue per day")
    st.altair_chart(
        alt.Chart(daily).mark_line(point=True).encode(
            x=alt.X("trip_date:T", title="Day"),
            y=alt.Y("total_revenue:Q", title="Revenue ($)"),
            tooltip=["trip_date:T", "trips:Q", alt.Tooltip("total_revenue:Q", format=",.0f")],
        ),
        use_container_width=True,
    )
    st.subheader("Average trip duration per day")
    st.altair_chart(
        alt.Chart(daily).mark_line().encode(
            x=alt.X("trip_date:T", title="Day"),
            y=alt.Y("avg_trip_duration_min:Q", title="Minutes", scale=alt.Scale(zero=False)),
            tooltip=["trip_date:T", "avg_trip_duration_min:Q", "median_trip_duration_min:Q"],
        ),
        use_container_width=True,
    )
    st.dataframe(daily, use_container_width=True, hide_index=True)

with tab_zones:
    months = sql(con, "SELECT DISTINCT trip_month FROM pickup_zone_kpis ORDER BY 1")["trip_month"].tolist()
    chosen = st.multiselect("Months", months, default=months)
    zones = sql(
        con,
        """
        SELECT community_name, sum(trips) AS trips, sum(total_revenue) AS total_revenue
        FROM pickup_zone_kpis WHERE list_contains(?, trip_month)
        GROUP BY 1 ORDER BY trips DESC LIMIT 10
        """,
        [chosen],
    )
    st.subheader("Top 10 pickup zones (community areas)")
    st.altair_chart(
        alt.Chart(zones).mark_bar().encode(
            x=alt.X("trips:Q", title="Trips"),
            y=alt.Y("community_name:N", sort="-x", title=None),
            tooltip=["community_name:N", "trips:Q", alt.Tooltip("total_revenue:Q", format=",.0f")],
        ),
        use_container_width=True,
    )
    st.dataframe(zones, use_container_width=True, hide_index=True)

with tab_demand:
    demand = sql(con, "SELECT * FROM hourly_demand")
    demand["weekday"] = demand["day_of_week"].map(lambda d: WEEKDAYS[int(d) - 1])
    st.subheader("Average trips per day, by weekday and pickup hour")
    st.altair_chart(
        alt.Chart(demand).mark_rect().encode(
            x=alt.X("pickup_hour:O", title="Pickup hour"),
            y=alt.Y("weekday:N", sort=WEEKDAYS, title=None),
            color=alt.Color("avg_trips_per_day:Q", title="Trips", scale=alt.Scale(scheme="blues")),
            tooltip=["weekday:N", "pickup_hour:O", "avg_trips_per_day:Q"],
        ),
        use_container_width=True,
    )

with tab_payments:
    payments = sql(
        con,
        """
        SELECT payment_type, sum(trips) AS trips, sum(total_revenue) AS total_revenue,
               round(sum(avg_tip_pct * trips) / sum(CASE WHEN avg_tip_pct IS NOT NULL THEN trips END), 2) AS avg_tip_pct
        FROM payment_type_kpis GROUP BY 1 ORDER BY trips DESC
        """,
    )
    st.subheader("Payment types")
    st.caption("Tip rate is only shown for electronic payments: cash tips are not recorded in the source.")
    st.dataframe(payments, use_container_width=True, hide_index=True)

with tab_quality:
    if "data_quality_results" in missing:
        st.info("No data-quality result yet.")
    else:
        st.subheader("Latest result of each data-quality check")
        st.dataframe(
            sql(
                con,
                """
                SELECT layer, check_name, scope, CASE WHEN passed THEN 'PASS' WHEN severity = 'warn' THEN 'WARN'
                       ELSE 'FAIL' END AS status, observed, expected, checked_at
                FROM data_quality_results
                QUALIFY row_number() OVER (PARTITION BY layer, check_name, scope ORDER BY checked_at DESC) = 1
                ORDER BY layer DESC, scope, check_name
                """,
            ),
            use_container_width=True,
            hide_index=True,
        )

with tab_sql:
    st.caption("Tables: " + ", ".join(t for t in TABLES if t not in missing))
    query = st.text_area("SQL (DuckDB)", "SELECT * FROM daily_kpis ORDER BY total_revenue DESC LIMIT 10", height=120)
    try:
        st.dataframe(sql(con, query), use_container_width=True, hide_index=True)
    except Exception as e:  # noqa: BLE001 - show the SQL error to the user
        st.error(str(e))
