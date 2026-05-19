from __future__ import annotations

import os
from datetime import UTC, datetime

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url


SEVERITIES = ["ALL", "INFO", "WARNING", "ERROR", "CRITICAL"]


def _now_utc_label() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


def _build_database_url() -> str:
    user = os.getenv("POSTGRES_USER")
    password = os.getenv("POSTGRES_PASSWORD")
    db_name = os.getenv("POSTGRES_DB")
    host = os.getenv("POSTGRES_HOST", "db")
    port = os.getenv("POSTGRES_PORT", "5432")

    if not user or not password or not db_name:
        raise RuntimeError(
            "Set DATABASE_URL or POSTGRES_USER/POSTGRES_PASSWORD/POSTGRES_DB"
        )

    return f"postgresql+psycopg://{user}:{password}@{host}:{port}/{db_name}"


@st.cache_resource
def get_engine():
    raw = os.getenv("DATABASE_URL") or _build_database_url()
    url = make_url(raw)
    if url.drivername.startswith("postgresql"):
        url = url.set(drivername="postgresql+psycopg")
    # Create a small pool; Streamlit reruns frequently.
    return create_engine(
        url,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=5,
        connect_args={"connect_timeout": 3},
    )


@st.cache_data(ttl=2)
def fetch_kpis() -> dict:
    engine = get_engine()
    with engine.connect() as conn:
        total_volume = conn.execute(text("SELECT COUNT(*) FROM logs")).scalar_one()
        breach_counter = conn.execute(
            text("SELECT COUNT(*) FROM logs WHERE level = 'CRITICAL'")
        ).scalar_one()
        node_mesh = conn.execute(
            text("SELECT COUNT(DISTINCT service_name) FROM logs")
        ).scalar_one()

    return {
        "total_volume": int(total_volume),
        "breach_counter": int(breach_counter),
        "node_mesh": int(node_mesh),
    }


@st.cache_data(ttl=5)
def fetch_origin_services() -> list[str]:
    engine = get_engine()
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT DISTINCT service_name
                FROM logs
                WHERE service_name IS NOT NULL
                ORDER BY service_name
                """
            )
        ).fetchall()
    return [r[0] for r in rows]


@st.cache_data(ttl=2)
def fetch_logs(*, severity: str, origin_service: str | None, limit: int) -> pd.DataFrame:
    engine = get_engine()

    where = []
    params: dict[str, object] = {"limit": int(limit)}

    if severity and severity != "ALL":
        where.append("level = :severity")
        params["severity"] = severity

    if origin_service:
        where.append("service_name = :service_name")
        params["service_name"] = origin_service

    where_sql = " WHERE " + " AND ".join(where) if where else ""

    query = text(
        f"""
        SELECT
            id AS "ID",
            timestamp AS "Timestamp",
            service_name AS "Origin Service",
            level::text AS "Severity Level",
            message AS "Payload Message"
        FROM logs
        {where_sql}
        ORDER BY timestamp DESC, id DESC
        LIMIT :limit
        """
    )

    with engine.connect() as conn:
        return pd.read_sql_query(query, conn, params=params)


@st.cache_data(ttl=3)
def fetch_severity_distribution(*, severity: str, origin_service: str | None) -> pd.DataFrame:
    engine = get_engine()

    where = []
    params: dict[str, object] = {}

    if severity and severity != "ALL":
        where.append("level = :severity")
        params["severity"] = severity

    if origin_service:
        where.append("service_name = :service_name")
        params["service_name"] = origin_service

    where_sql = " WHERE " + " AND ".join(where) if where else ""

    query = text(
        f"""
        SELECT level::text AS severity, COUNT(*) AS count
        FROM logs
        {where_sql}
        GROUP BY level
        """
    )

    with engine.connect() as conn:
        df = pd.read_sql_query(query, conn, params=params)

    # Ensure stable, strict ordering.
    order = [s for s in SEVERITIES if s != "ALL"]
    df["severity"] = pd.Categorical(df["severity"], categories=order, ordered=True)
    df = df.sort_values("severity")
    return df.set_index("severity")[["count"]]


@st.cache_data(ttl=3)
def fetch_node_volumetrics(*, severity: str, origin_service: str | None, top_n: int = 20) -> pd.DataFrame:
    engine = get_engine()

    where = []
    params: dict[str, object] = {"top_n": int(top_n)}

    if severity and severity != "ALL":
        where.append("level = :severity")
        params["severity"] = severity

    if origin_service:
        where.append("service_name = :service_name")
        params["service_name"] = origin_service

    where_sql = " WHERE " + " AND ".join(where) if where else ""

    query = text(
        f"""
        SELECT service_name AS node, COUNT(*) AS count
        FROM logs
        {where_sql}
        GROUP BY service_name
        ORDER BY COUNT(*) DESC
        LIMIT :top_n
        """
    )

    with engine.connect() as conn:
        df = pd.read_sql_query(query, conn, params=params)

    if df.empty:
        return df

    return df.set_index("node")[["count"]]


def main() -> None:
    st.set_page_config(
        page_title="Sentinel",
        layout="wide",
        initial_sidebar_state="expanded",
    )

    # 1) Command Center (Top Header)
    st.title("Sentinel Log Network Engine")
    st.caption(f"System status: live • Last refresh: {_now_utc_label()}")

    try:
        kpis = fetch_kpis()
        m1, m2, m3 = st.columns(3)
        with m1:
            st.metric("Total Volume", f"{kpis['total_volume']:,}")
        with m2:
            st.metric("Breach Counter", f"{kpis['breach_counter']:,}")
        with m3:
            st.metric("Node Mesh Count", f"{kpis['node_mesh']:,}")
    except Exception as exc:  # noqa: BLE001
        st.error("Database connection failed. Set DATABASE_URL and reload.")
        st.exception(exc)
        st.stop()

    st.divider()

    # 2) Control Column (Left Sidebar)
    st.sidebar.header("Control Column")

    severity = st.sidebar.selectbox("Severity Level", SEVERITIES, index=0)

    services = ["ALL"] + fetch_origin_services()
    origin_service_selected = st.sidebar.selectbox(
        "Origin Service",
        services,
        index=0,
    )
    origin_service = None if origin_service_selected == "ALL" else origin_service_selected

    limit = st.sidebar.slider(
        "View Page Threshold",
        min_value=25,
        max_value=500,
        value=200,
        step=25,
    )

    # 3) Main Terminal Grid (Center Frame)
    st.subheader("Main Terminal Grid")

    logs_df = fetch_logs(severity=severity, origin_service=origin_service, limit=limit)

    st.dataframe(
        logs_df,
        use_container_width=True,
        hide_index=True,
    )

    # 4) Telemetry Distribution Matrix (Bottom Row)
    st.divider()
    st.subheader("Telemetry Distribution Matrix")

    c1, c2 = st.columns(2)

    with c1:
        st.caption("Incident Spread")
        spread_df = fetch_severity_distribution(severity=severity, origin_service=origin_service)
        st.bar_chart(spread_df)

    with c2:
        st.caption("Node Volumetrics")
        nodes_df = fetch_node_volumetrics(severity=severity, origin_service=origin_service)
        if nodes_df.empty:
            st.info("No data for current filters.")
        else:
            st.bar_chart(nodes_df)


if __name__ == "__main__":
    main()
