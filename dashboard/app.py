"""DATAFLOW — Interactive Weather Analytics & Data Engineering Monitoring Dashboard."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from dashboard.queries import (  # noqa: E402
    fetch_available_cities,
    fetch_city_catalog,
    fetch_city_comparison,
    fetch_daily_weather_trends,
    fetch_data_quality_results,
    fetch_hourly_weather,
    fetch_monitoring_summary,
    fetch_observation_date_bounds,
    fetch_overview_kpis,
    fetch_pipeline_execution_history,
)
from database.connection import check_connection, fetch_table_counts  # noqa: E402

st.set_page_config(
    page_title="DATAFLOW | Weather Data Engineering Platform",
    page_icon="🌦️",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
        .block-container {
            padding-top: 1.5rem;
            padding-bottom: 2rem;
        }
        div[data-testid="stMetric"] {
            background-color: rgba(128, 128, 128, 0.08);
            border: 1px solid rgba(128, 128, 128, 0.2);
            border-radius: 10px;
            padding: 0.85rem 1rem;
        }
        .section-caption {
            color: #6b7280;
            font-size: 0.92rem;
            margin-bottom: 0.75rem;
        }
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_data(ttl=60, show_spinner=False)
def _cached_overview():
    return fetch_overview_kpis()


@st.cache_data(ttl=60, show_spinner=False)
def _cached_cities():
    return fetch_available_cities()


@st.cache_data(ttl=60, show_spinner=False)
def _cached_city_catalog():
    return fetch_city_catalog()


@st.cache_data(ttl=60, show_spinner=False)
def _cached_date_bounds():
    return fetch_observation_date_bounds()


@st.cache_data(ttl=60, show_spinner=False)
def _cached_hourly(cities: tuple[str, ...], data_type: str, start_d: date | None, end_d: date | None):
    return fetch_hourly_weather(
        cities=list(cities),
        data_type=data_type,
        start_date=start_d,
        end_date=end_d,
    )


@st.cache_data(ttl=60, show_spinner=False)
def _cached_daily_trends(cities: tuple[str, ...], data_type: str, start_d: date | None, end_d: date | None):
    return fetch_daily_weather_trends(
        cities=list(cities),
        data_type=data_type,
        start_date=start_d,
        end_date=end_d,
    )


@st.cache_data(ttl=60, show_spinner=False)
def _cached_city_comparison(cities: tuple[str, ...], data_type: str):
    return fetch_city_comparison(
        cities=list(cities),
        data_type=data_type,
    )


@st.cache_data(ttl=60, show_spinner=False)
def _cached_monitoring_summary():
    return fetch_monitoring_summary()


@st.cache_data(ttl=60, show_spinner=False)
def _cached_execution_history():
    return fetch_pipeline_execution_history(limit=100)


@st.cache_data(ttl=60, show_spinner=False)
def _cached_dq_results():
    return fetch_data_quality_results(limit=150)


@st.cache_data(ttl=60, show_spinner=False)
def _cached_table_counts():
    return fetch_table_counts()


def _render_overview_section() -> None:
    st.subheader("Overview")
    st.markdown(
        '<p class="section-caption">Live warehouse KPIs across Bronze, Silver, Gold, and Monitoring layers.</p>',
        unsafe_allow_html=True,
    )

    kpis = _cached_overview()
    latest_str = (
        kpis.latest_ingestion_time.strftime("%Y-%m-%d %H:%M UTC")
        if kpis.latest_ingestion_time is not None
        else "No runs yet"
    )
    avg_temp_str = f"{kpis.avg_temperature_c:.1f} °C" if kpis.avg_temperature_c is not None else "N/A"

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Total Weather Records", f"{kpis.total_weather_records:,}")
    c2.metric("Total Cities", f"{kpis.total_cities}")
    c3.metric("Latest Ingestion", latest_str)
    c4.metric("Pipeline Success Rate", f"{kpis.pipeline_success_rate:.1f}%")
    c5.metric("Average Temperature", avg_temp_str)


def _render_weather_analytics(
    selected_cities: list[str],
    data_type: str,
    start_date: date | None,
    end_date: date | None,
) -> None:
    if not selected_cities:
        st.info("No cities selected. Pick one or more cities — or click **All Cities** — in the sidebar.")
        return

    hourly_df = _cached_hourly(tuple(selected_cities), data_type, start_date, end_date)
    daily_df = _cached_daily_trends(tuple(selected_cities), data_type, start_date, end_date)
    city_df = _cached_city_comparison(tuple(selected_cities), data_type)

    if hourly_df.empty and daily_df.empty:
        st.info("No weather records match the active filters. Run the pipeline or adjust filters.")
        return

    # Row 1: Temperature & Humidity Trends
    col_temp, col_hum = st.columns(2)

    with col_temp:
        st.markdown("#### Temperature Trends")
        granularity = st.radio(
            "Temperature Series",
            options=["Hourly (°C)", "Daily Avg & 7d Moving Avg (°C)"],
            horizontal=True,
            key="temp_granularity",
        )
        if granularity == "Hourly (°C)" and not hourly_df.empty:
            fig_temp = px.line(
                hourly_df,
                x="observed_at",
                y="temperature_c",
                color="city_name",
                labels={"observed_at": "Timestamp (UTC)", "temperature_c": "Temperature (°C)", "city_name": "City"},
                hover_data=["data_type", "relative_humidity_pct"],
            )
        else:
            fig_temp = px.line(
                daily_df,
                x="observation_date",
                y="avg_temperature_c",
                color="city_name",
                markers=True,
                labels={"observation_date": "Date", "avg_temperature_c": "Avg Temp (°C)", "city_name": "City"},
                hover_data=["min_temperature_c", "max_temperature_c", "temp_7d_moving_avg_c"],
            )
        fig_temp.update_layout(
            height=380,
            legend_title_text="City",
            showlegend=len(selected_cities) <= 20,
            margin=dict(t=20, b=20),
        )
        st.plotly_chart(fig_temp, width="stretch")

    with col_hum:
        st.markdown("#### Humidity Trends")
        if not hourly_df.empty:
            fig_hum = px.line(
                hourly_df,
                x="observed_at",
                y="relative_humidity_pct",
                color="city_name",
                labels={
                    "observed_at": "Timestamp (UTC)",
                    "relative_humidity_pct": "Relative Humidity (%)",
                    "city_name": "City",
                },
            )
            fig_hum.update_layout(
                height=425,
                legend_title_text="City",
                showlegend=len(selected_cities) <= 20,
                margin=dict(t=20, b=20),
            )
            st.plotly_chart(fig_hum, width="stretch")

    # Row 2: Rainfall Analysis & Wind Speed Comparison
    col_rain, col_wind = st.columns(2)

    with col_rain:
        st.markdown("#### Rainfall Analysis")
        if not daily_df.empty:
            fig_rain = px.bar(
                daily_df,
                x="observation_date",
                y="total_precipitation_mm",
                color="city_name",
                barmode="group",
                labels={
                    "observation_date": "Date",
                    "total_precipitation_mm": "Total Precipitation (mm)",
                    "city_name": "City",
                },
            )
            fig_rain.update_layout(
                height=380,
                legend_title_text="City",
                showlegend=len(selected_cities) <= 20,
                margin=dict(t=20, b=20),
            )
            st.plotly_chart(fig_rain, width="stretch")

    with col_wind:
        st.markdown("#### Wind Speed Comparison")
        if not city_df.empty:
            wind_df = city_df.sort_values("max_wind_speed_kmh", ascending=False)
            if len(wind_df) > 20:
                st.caption(f"Showing top 20 windiest cities (out of {len(wind_df)} selected).")
                wind_df = wind_df.head(20)
            fig_wind = go.Figure(
                data=[
                    go.Bar(
                        name="Avg Wind (km/h)",
                        x=wind_df["city_name"],
                        y=wind_df["avg_wind_speed_kmh"],
                    ),
                    go.Bar(
                        name="Max Wind (km/h)",
                        x=wind_df["city_name"],
                        y=wind_df["max_wind_speed_kmh"],
                    ),
                ]
            )
            fig_wind.update_layout(
                barmode="group",
                height=380,
                xaxis_title="City",
                yaxis_title="Wind Speed (km/h)",
                margin=dict(t=20, b=20),
            )
            st.plotly_chart(fig_wind, width="stretch")

    # Row 3: Interactive India Weather Map & City-Wise Multi-Metric Comparison
    st.markdown("#### India Weather Map & City-Wise Comparison")
    if not city_df.empty:
        col_map, col_scatter = st.columns([1.05, 1.0])
        with col_map:
            fig_map = px.scatter_geo(
                city_df,
                lat="latitude",
                lon="longitude",
                color="avg_temperature_c",
                color_continuous_scale="RdYlBu_r",
                hover_name="city_name",
                hover_data={
                    "state": True,
                    "avg_temperature_c": ":.1f",
                    "avg_humidity_pct": ":.1f",
                    "total_precipitation_mm": ":.2f",
                    "avg_wind_speed_kmh": ":.1f",
                    "latitude": False,
                    "longitude": False,
                },
                labels={"avg_temperature_c": "Avg Temp (°C)"},
            )
            fig_map.update_traces(marker=dict(size=9, opacity=0.88, line=dict(width=0.6, color="#1f2937")))
            fig_map.update_geos(
                scope="asia",
                center=dict(lat=22.0, lon=79.5),
                lataxis_range=[6.0, 38.0],
                lonaxis_range=[67.0, 98.0],
                showcountries=True,
                countrycolor="#9ca3af",
                showland=True,
                landcolor="rgba(128,128,128,0.12)",
                showocean=True,
                oceancolor="rgba(59,130,246,0.06)",
            )
            fig_map.update_layout(height=400, margin=dict(t=10, b=10, l=0, r=0))
            st.plotly_chart(fig_map, width="stretch")

        with col_scatter:
            fig_compare = px.scatter(
                city_df,
                x="avg_temperature_c",
                y="avg_humidity_pct",
                size=city_df["total_precipitation_mm"].clip(lower=1.0),
                color="state" if len(city_df) > 20 else "city_name",
                text="city_name" if len(city_df) <= 20 else None,
                hover_name="city_name",
                labels={
                    "avg_temperature_c": "Avg Temperature (°C)",
                    "avg_humidity_pct": "Avg Humidity (%)",
                    "city_name": "City",
                    "state": "State / UT",
                },
                hover_data=[
                    "state",
                    "min_temperature_c",
                    "max_temperature_c",
                    "total_precipitation_mm",
                    "avg_wind_speed_kmh",
                ],
            )
            if len(city_df) <= 20:
                fig_compare.update_traces(textposition="top center")
            fig_compare.update_layout(
                height=400,
                showlegend=len(city_df) <= 15,
                margin=dict(t=20, b=20),
            )
            st.plotly_chart(fig_compare, width="stretch")

        display_df = city_df.rename(
            columns={
                "city_name": "City",
                "state": "State",
                "record_count": "Records",
                "avg_temperature_c": "Avg Temp (°C)",
                "min_temperature_c": "Min Temp (°C)",
                "max_temperature_c": "Max Temp (°C)",
                "avg_humidity_pct": "Avg Humidity (%)",
                "total_precipitation_mm": "Total Rain (mm)",
                "avg_wind_speed_kmh": "Avg Wind (km/h)",
            }
        )[
            [
                "City",
                "State",
                "Records",
                "Avg Temp (°C)",
                "Min Temp (°C)",
                "Max Temp (°C)",
                "Avg Humidity (%)",
                "Total Rain (mm)",
                "Avg Wind (km/h)",
            ]
        ]
        st.dataframe(display_df, width="stretch", hide_index=True, height=340)


def _render_monitoring_section() -> None:
    st.markdown("#### Pipeline Execution Summary")
    summary = _cached_monitoring_summary()
    m1, m2, m3, m4, m5 = st.columns(5)
    m1.metric("Total Task Executions", f"{summary.total_executions:,}")
    m2.metric("Successful Runs", f"{summary.successful_runs:,}")
    m3.metric("Failed Runs", f"{summary.failed_runs:,}")
    m4.metric("Records Extracted", f"{summary.total_records_extracted:,}")
    m5.metric("Records Processed", f"{summary.total_records_processed:,}")

    exec_df = _cached_execution_history()
    dq_df = _cached_dq_results()

    col_exec_chart, col_dq_chart = st.columns(2)
    with col_exec_chart:
        st.markdown("#### Task Execution Outcomes")
        if exec_df.empty:
            st.info("No pipeline execution logs recorded yet.")
        else:
            status_counts = (
                exec_df.groupby(["task_name", "status"], as_index=False)["execution_id"]
                .count()
                .rename(columns={"execution_id": "executions"})
            )
            fig_status = px.bar(
                status_counts,
                x="task_name",
                y="executions",
                color="status",
                color_discrete_map={"SUCCESS": "#16a34a", "FAILED": "#dc2626", "STARTED": "#f59e0b"},
                labels={"task_name": "Task", "executions": "Count", "status": "Status"},
            )
            fig_status.update_layout(height=340, xaxis_tickangle=-25, margin=dict(t=20, b=20))
            st.plotly_chart(fig_status, width="stretch")

    with col_dq_chart:
        st.markdown("#### Data Quality Results by Layer")
        if dq_df.empty:
            st.info("No data quality results recorded yet.")
        else:
            dq_counts = (
                dq_df.groupby(["layer", "status"], as_index=False)["dq_id"]
                .count()
                .rename(columns={"dq_id": "checks"})
            )
            fig_dq = px.bar(
                dq_counts,
                x="layer",
                y="checks",
                color="status",
                color_discrete_map={"PASS": "#16a34a", "FAIL": "#dc2626", "WARN": "#f59e0b"},
                labels={"layer": "Layer", "checks": "Checks", "status": "Outcome"},
            )
            fig_dq.update_layout(height=340, margin=dict(t=20, b=20))
            st.plotly_chart(fig_dq, width="stretch")

    st.markdown("#### Pipeline Execution History")
    if not exec_df.empty:
        status_filter = st.multiselect(
            "Filter by Status",
            options=sorted(exec_df["status"].unique().tolist()),
            default=sorted(exec_df["status"].unique().tolist()),
            key="exec_status_filter",
        )
        filtered_exec = exec_df[exec_df["status"].isin(status_filter)] if status_filter else exec_df
        st.dataframe(filtered_exec, width="stretch", hide_index=True, height=300)

    st.markdown("#### Data Quality Audit Log")
    if not dq_df.empty:
        st.dataframe(dq_df, width="stretch", hide_index=True, height=300)


def main() -> None:
    st.title("DATAFLOW — Weather Data Engineering Platform")

    if not check_connection(max_attempts=1, delay_seconds=0):
        st.error(
            "Unable to connect to the PostgreSQL warehouse. "
            "Verify `.env` settings and ensure the PostgreSQL service is running."
        )
        st.stop()

    # Sidebar controls
    with st.sidebar:
        st.header("Controls & Filters")
        if st.button("Refresh Warehouse Data", width="stretch"):
            st.cache_data.clear()
            st.rerun()

        catalog_df = _cached_city_catalog()
        all_states = sorted(catalog_df["state"].dropna().unique().tolist()) if not catalog_df.empty else []
        available_cities = (
            catalog_df["city_name"].tolist() if not catalog_df.empty else _cached_cities()
        )
        default_metros = [
            c
            for c in ("Bengaluru", "Chennai", "Delhi", "Hyderabad", "Kolkata", "Mumbai")
            if c in available_cities
        ] or available_cities[:6]

        selected_states = st.multiselect(
            "Filter by State / UT",
            options=all_states,
            default=[],
            placeholder="All 36 States & UTs",
        )
        if selected_states and not catalog_df.empty:
            filtered_city_options = catalog_df[catalog_df["state"].isin(selected_states)][
                "city_name"
            ].tolist()
        else:
            filtered_city_options = available_cities

        if "selected_cities" not in st.session_state:
            st.session_state["selected_cities"] = list(default_metros)
            st.session_state["_prev_selected_states"] = list(selected_states)
        else:
            prev_states = st.session_state.get("_prev_selected_states", [])
            if selected_states != prev_states:
                st.session_state["_prev_selected_states"] = list(selected_states)
                if selected_states:
                    st.session_state["selected_cities"] = list(filtered_city_options)
                elif not st.session_state["selected_cities"]:
                    st.session_state["selected_cities"] = list(default_metros)
            else:
                st.session_state["selected_cities"] = [
                    c for c in st.session_state["selected_cities"] if c in filtered_city_options
                ]

        col_all, col_metro, col_clear = st.columns(3)
        if col_all.button("All Cities", width="stretch"):
            st.session_state["selected_cities"] = list(filtered_city_options)
            st.rerun()
        if col_metro.button("Metros", width="stretch"):
            st.session_state["selected_cities"] = [
                c for c in default_metros if c in filtered_city_options
            ] or filtered_city_options[:6]
            st.rerun()
        if col_clear.button("Clear", width="stretch"):
            st.session_state["selected_cities"] = []
            st.rerun()

        selected_cities = st.multiselect(
            f"Cities ({len(filtered_city_options)} available)",
            options=filtered_city_options,
            key="selected_cities",
            placeholder="Search or select cities...",
        )
        data_type = st.selectbox(
            "Endpoint Type",
            options=["all", "forecast", "archive"],
            index=0,
        )

        # Derive date picker bounds via lightweight MIN/MAX query
        min_d, max_d = _cached_date_bounds()
        start_date_val: date | None = None
        end_date_val: date | None = None
        if min_d is not None and max_d is not None:
            date_range = st.date_input(
                "Observation Date Range",
                value=(min_d, max_d),
                min_value=min_d,
                max_value=max_d,
            )
            if isinstance(date_range, tuple) and len(date_range) == 2:
                start_date_val, end_date_val = date_range

        st.divider()
        st.subheader("Warehouse Layer Counts")
        try:
            counts = _cached_table_counts()
            for table_name, cnt in counts.items():
                st.caption(f"`{table_name}`: **{cnt:,}**")
        except Exception as exc:
            st.caption(f"Counts unavailable: {exc}")

    _render_overview_section()
    st.divider()

    tab_analytics, tab_monitoring = st.tabs(
        ["Weather Analytics", "Data Engineering Monitoring"]
    )
    with tab_analytics:
        _render_weather_analytics(
            selected_cities=selected_cities,
            data_type=data_type,
            start_date=start_date_val,
            end_date=end_date_val,
        )

    with tab_monitoring:
        _render_monitoring_section()


if __name__ == "__main__":
    main()
