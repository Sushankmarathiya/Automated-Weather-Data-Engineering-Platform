"""DataFlow – Weather Intelligence Platform (Interactive Streamlit Analytics UI)."""

from __future__ import annotations

import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from dashboard.components.motion_widgets import (  # noqa: E402
    apply_bright_motion_layout,
    build_timelapse_comparison_figure,
    render_animated_kpi_cards,
    render_data_lineage_flow,
    render_hero_header,
    style_spline_area_traces,
)
from dashboard.queries import (  # noqa: E402
    compute_data_freshness_sla,
    fetch_available_cities,
    fetch_city_catalog,
    fetch_daily_temperature_analytics,
    fetch_daily_weather_trends,
    fetch_data_quality_results,
    fetch_enriched_hourly_observations,
    fetch_filtered_weather_kpis,
    fetch_ingestion_logs_table,
    fetch_live_weather_snapshot,
    fetch_location_comparison_analytics,
    fetch_monitoring_summary,
    fetch_monthly_weather_trends,
    fetch_observation_date_bounds,
    fetch_overview_kpis,
    fetch_pipeline_execution_history,
    fetch_pipeline_runs_table,
    fetch_pipeline_status_overview,
)
from dashboard.styles import BRIGHT_PALETTE, inject_bright_motion_theme  # noqa: E402
from database.connection import check_connection, fetch_table_counts  # noqa: E402

st.set_page_config(
    page_title="DataFlow – Weather Intelligence Platform",
    page_icon="🌦️",
    layout="wide",
    initial_sidebar_state="expanded",
)

inject_bright_motion_theme()

WEATHER_METRIC_CONFIG: dict[str, dict[str, str]] = {
    "Temperature (°C)": {
        "hourly_col": "temperature_c",
        "daily_col": "avg_temperature_c",
        "city_col": "avg_temperature_c",
        "unit": "°C",
        "colorscale": "YlOrRd",
    },
    "Relative Humidity (%)": {
        "hourly_col": "relative_humidity_pct",
        "daily_col": "avg_humidity_pct",
        "city_col": "avg_humidity_pct",
        "unit": "%",
        "colorscale": "PuBu",
    },
    "Precipitation / Rainfall (mm)": {
        "hourly_col": "precipitation_mm",
        "daily_col": "total_precipitation_mm",
        "city_col": "total_precipitation_mm",
        "unit": "mm",
        "colorscale": "Blues",
    },
    "Wind Speed (km/h)": {
        "hourly_col": "wind_speed_kmh",
        "daily_col": "avg_wind_speed_kmh",
        "city_col": "avg_wind_speed_kmh",
        "unit": "km/h",
        "colorscale": "Teal",
    },
    "Surface Pressure (hPa)": {
        "hourly_col": "surface_pressure_hpa",
        "daily_col": "avg_temperature_c",
        "city_col": "avg_temperature_c",
        "unit": "hPa",
        "colorscale": "Viridis",
    },
}


# ==============================================================================
# CACHED POSTGRESQL & DBT QUERY WRAPPERS
# ==============================================================================


@st.cache_data(ttl=60, show_spinner=False)
def _cached_overview():
    return fetch_overview_kpis()


@st.cache_data(ttl=60, show_spinner=False)
def _cached_filtered_kpis(
    cities: tuple[str, ...], data_type: str, start_d: date | None, end_d: date | None
):
    return fetch_filtered_weather_kpis(
        cities=list(cities),
        data_type=data_type,
        start_date=start_d,
        end_date=end_d,
    )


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
def _cached_hourly_enriched(
    cities: tuple[str, ...], data_type: str, start_d: date | None, end_d: date | None
):
    return fetch_enriched_hourly_observations(
        cities=list(cities),
        data_type=data_type,
        start_date=start_d,
        end_date=end_d,
    )


@st.cache_data(ttl=60, show_spinner=False)
def _cached_live_snapshot(cities: tuple[str, ...]):
    return fetch_live_weather_snapshot(cities=list(cities))


@st.cache_data(ttl=60, show_spinner=False)
def _cached_daily_trends(
    cities: tuple[str, ...], data_type: str, start_d: date | None, end_d: date | None
):
    return fetch_daily_weather_trends(
        cities=list(cities),
        data_type=data_type,
        start_date=start_d,
        end_date=end_d,
    )


@st.cache_data(ttl=60, show_spinner=False)
def _cached_daily_temp_mart(
    cities: tuple[str, ...], data_type: str, start_d: date | None, end_d: date | None
):
    return fetch_daily_temperature_analytics(
        cities=list(cities),
        data_type=data_type,
        start_date=start_d,
        end_date=end_d,
    )


@st.cache_data(ttl=60, show_spinner=False)
def _cached_monthly_trends(cities: tuple[str, ...], data_type: str):
    return fetch_monthly_weather_trends(cities=list(cities), data_type=data_type)


@st.cache_data(ttl=60, show_spinner=False)
def _cached_location_comparison(cities: tuple[str, ...], data_type: str):
    return fetch_location_comparison_analytics(cities=list(cities), data_type=data_type)


@st.cache_data(ttl=60, show_spinner=False)
def _cached_monitoring_summary():
    return fetch_monitoring_summary()


@st.cache_data(ttl=60, show_spinner=False)
def _cached_pipeline_status():
    return fetch_pipeline_status_overview()


@st.cache_data(ttl=60, show_spinner=False)
def _cached_execution_history():
    return fetch_pipeline_execution_history(limit=150)


@st.cache_data(ttl=60, show_spinner=False)
def _cached_pipeline_runs():
    return fetch_pipeline_runs_table(limit=60)


@st.cache_data(ttl=60, show_spinner=False)
def _cached_ingestion_logs():
    return fetch_ingestion_logs_table(limit=150)


@st.cache_data(ttl=60, show_spinner=False)
def _cached_dq_results():
    return fetch_data_quality_results(limit=200)


@st.cache_data(ttl=60, show_spinner=False)
def _cached_table_counts():
    return fetch_table_counts()


# ==============================================================================
# SHARED HELPERS
# ==============================================================================


def _render_csv_export(
    df: pd.DataFrame,
    *,
    label: str,
    filename: str,
    key: str,
) -> None:
    if df.empty:
        return
    csv_bytes = df.to_csv(index=False).encode("utf-8")
    st.download_button(
        label=label,
        data=csv_bytes,
        file_name=filename,
        mime="text/csv",
        key=key,
    )


def _format_utc(dt: datetime | None) -> str:
    if dt is None:
        return "No runs yet"
    return dt.strftime("%Y-%m-%d %H:%M UTC")


def _build_india_geo_map(
    df: pd.DataFrame,
    *,
    color_col: str,
    color_label: str,
    colorscale: str = "YlOrRd",
    height: int = 410,
) -> go.Figure:
    hover_cfg: dict[str, Any] = {
        "state": True,
        "latitude": False,
        "longitude": False,
    }
    for col, fmt in (
        ("avg_temperature_c", ":.1f"),
        ("temperature_c", ":.1f"),
        ("avg_humidity_pct", ":.1f"),
        ("relative_humidity_pct", ":.1f"),
        ("total_precipitation_mm", ":.2f"),
        ("precipitation_mm", ":.2f"),
        ("avg_wind_speed_kmh", ":.1f"),
        ("wind_speed_kmh", ":.1f"),
    ):
        if col in df.columns:
            hover_cfg[col] = fmt

    fig_map = px.scatter_geo(
        df,
        lat="latitude",
        lon="longitude",
        color=color_col,
        color_continuous_scale=colorscale,
        hover_name="city_name",
        hover_data=hover_cfg,
        labels={color_col: color_label},
    )
    fig_map.update_traces(
        marker=dict(size=10, opacity=0.92, line=dict(width=0.9, color="#FFFFFF"))
    )
    fig_map.update_geos(
        scope="asia",
        center=dict(lat=22.0, lon=79.5),
        lataxis_range=[6.0, 38.0],
        lonaxis_range=[67.0, 98.0],
        showcountries=True,
        countrycolor="#CBD5E1",
        showland=True,
        landcolor="#F8FAFC",
        showocean=True,
        oceancolor="#EFF6FF",
        bgcolor="rgba(0,0,0,0)",
    )
    apply_bright_motion_layout(
        fig_map,
        height=height,
        showlegend=False,
        margin={"t": 12, "b": 12, "l": 0, "r": 0},
    )
    return fig_map


# ==============================================================================
# SECTION 1: OVERVIEW
# ==============================================================================


def _render_overview_section(
    selected_cities: list[str],
    data_type: str,
    start_date: date | None,
    end_date: date | None,
    selected_metric: str,
) -> None:
    st.subheader("Overview")
    st.markdown(
        '<p class="section-caption">Executive KPI summary and cross-city spatial snapshot served directly from PostgreSQL &amp; dbt Gold marts.</p>',
        unsafe_allow_html=True,
    )

    fkpis = _cached_filtered_kpis(tuple(selected_cities), data_type, start_date, end_date)
    scope_note = f"{fkpis.city_count:,} selected cities ({data_type})"

    cards = [
        {
            "label": "Average Temperature",
            "value": fkpis.avg_temperature_c,
            "decimals": 1,
            "suffix": " °C",
            "display_text": (
                f"{fkpis.avg_temperature_c:.1f} °C" if fkpis.avg_temperature_c is not None else "N/A"
            ),
            "subtitle": f"Mean across {scope_note}",
            "accent": "#3B82F6",
        },
        {
            "label": "Maximum Temperature",
            "value": fkpis.max_temperature_c,
            "decimals": 1,
            "suffix": " °C",
            "display_text": (
                f"{fkpis.max_temperature_c:.1f} °C" if fkpis.max_temperature_c is not None else "N/A"
            ),
            "subtitle": "Peak recorded hourly reading",
            "accent": "#EF4444",
        },
        {
            "label": "Minimum Temperature",
            "value": fkpis.min_temperature_c,
            "decimals": 1,
            "suffix": " °C",
            "display_text": (
                f"{fkpis.min_temperature_c:.1f} °C" if fkpis.min_temperature_c is not None else "N/A"
            ),
            "subtitle": "Lowest recorded hourly reading",
            "accent": "#0EA5E9",
        },
        {
            "label": "Average Humidity",
            "value": fkpis.avg_humidity_pct,
            "decimals": 1,
            "suffix": "%",
            "display_text": (
                f"{fkpis.avg_humidity_pct:.1f}%" if fkpis.avg_humidity_pct is not None else "N/A"
            ),
            "subtitle": "Mean relative humidity",
            "accent": "#6366F1",
        },
        {
            "label": "Total Rainfall",
            "value": fkpis.total_rainfall_mm,
            "decimals": 1,
            "suffix": " mm",
            "display_text": f"{fkpis.total_rainfall_mm:,.1f} mm",
            "subtitle": "Cumulative filtered precipitation",
            "accent": "#06B6D4",
        },
        {
            "label": "Total Observations",
            "value": fkpis.total_observations,
            "decimals": 0,
            "display_text": f"{fkpis.total_observations:,}",
            "subtitle": "PostgreSQL fact weather rows",
            "accent": "#10B981",
            "pulse": True,
            "pulse_color": "#10B981",
        },
    ]
    render_animated_kpi_cards(cards, height=296, columns=3)

    if not selected_cities:
        st.info("Select one or more cities in the sidebar to inspect charts and maps.")
        return

    hourly_df = _cached_hourly_enriched(tuple(selected_cities), data_type, start_date, end_date)
    city_df = _cached_location_comparison(tuple(selected_cities), data_type)

    if hourly_df.empty and city_df.empty:
        st.info("No observations match the active sidebar filters.")
        return

    metric_meta = WEATHER_METRIC_CONFIG[selected_metric]
    hourly_col = metric_meta["hourly_col"]
    city_col = metric_meta["city_col"]
    few_cities = len(selected_cities) <= 8
    show_legend = len(selected_cities) <= 18

    col_trend, col_map = st.columns([1.2, 1.0])
    with col_trend:
        st.markdown(f"#### {selected_metric} — Recent Trajectory")
        if not hourly_df.empty and hourly_col in hourly_df.columns and hourly_df[hourly_col].notna().any():
            fig_ov = px.line(
                hourly_df,
                x="observed_at",
                y=hourly_col,
                color="city_name",
                labels={
                    "observed_at": "Timestamp (UTC)",
                    hourly_col: selected_metric,
                    "city_name": "City",
                },
                hover_data=["data_type", "weather_condition"],
                color_discrete_sequence=list(BRIGHT_PALETTE),
            )
            style_spline_area_traces(fig_ov, add_gradient_fill=few_cities)
            apply_bright_motion_layout(fig_ov, height=390, showlegend=show_legend)
            st.plotly_chart(fig_ov, width="stretch")
        else:
            st.info(f"No `{hourly_col}` readings available for the current selection.")

    with col_map:
        st.markdown("#### India Spatial Weather Map")
        if not city_df.empty and city_col in city_df.columns:
            fig_map = _build_india_geo_map(
                city_df,
                color_col=city_col,
                color_label=selected_metric,
                colorscale=metric_meta["colorscale"],
                height=390,
            )
            st.plotly_chart(fig_map, width="stretch")

    col_exp_left, _ = st.columns([1, 3])
    with col_exp_left:
        _render_csv_export(
            hourly_df if not hourly_df.empty else city_df,
            label="Export Filtered Observations (CSV)",
            filename="dataflow_filtered_weather.csv",
            key="export_overview_csv",
        )


# ==============================================================================
# SECTION 2: LIVE WEATHER (FROM POSTGRESQL LATEST SNAPSHOT)
# ==============================================================================


def _render_live_weather_section(selected_cities: list[str], selected_metric: str) -> None:
    st.subheader("Live Weather Snapshot")
    st.markdown(
        '<p class="section-caption">Latest stored observation per city queried directly from PostgreSQL (zero live API calls).</p>',
        unsafe_allow_html=True,
    )

    if not selected_cities:
        st.info("Select one or more cities in the sidebar to inspect latest weather snapshots.")
        return

    live_df = _cached_live_snapshot(tuple(selected_cities))
    if live_df.empty:
        st.info("No stored observations found for the selected cities.")
        return

    latest_ts = pd.to_datetime(live_df["observed_at"], utc=True).max()
    avg_temp = live_df["temperature_c"].mean()
    avg_hum = live_df["relative_humidity_pct"].mean()
    avg_wind = live_df["wind_speed_kmh"].mean()
    pressure_series = live_df["surface_pressure_hpa"].dropna()
    avg_press = float(pressure_series.mean()) if not pressure_series.empty else None

    live_cards = [
        {
            "label": "Cities Reported",
            "value": len(live_df),
            "decimals": 0,
            "display_text": f"{len(live_df)}",
            "subtitle": f"Latest slot: {latest_ts.strftime('%Y-%m-%d %H:%M UTC')}",
            "accent": "#10B981",
            "pulse": True,
            "pulse_color": "#10B981",
        },
        {
            "label": "Snapshot Mean Temp",
            "value": round(float(avg_temp), 1) if pd.notna(avg_temp) else None,
            "decimals": 1,
            "suffix": " °C",
            "display_text": f"{avg_temp:.1f} °C" if pd.notna(avg_temp) else "N/A",
            "subtitle": "Across latest city readings",
            "accent": "#3B82F6",
        },
        {
            "label": "Snapshot Humidity",
            "value": round(float(avg_hum), 1) if pd.notna(avg_hum) else None,
            "decimals": 1,
            "suffix": "%",
            "display_text": f"{avg_hum:.1f}%" if pd.notna(avg_hum) else "N/A",
            "subtitle": "Latest relative humidity",
            "accent": "#6366F1",
        },
        {
            "label": "Mean Wind / Pressure",
            "value": round(float(avg_wind), 1) if pd.notna(avg_wind) else None,
            "decimals": 1,
            "suffix": " km/h",
            "display_text": f"{avg_wind:.1f} km/h" if pd.notna(avg_wind) else "N/A",
            "subtitle": (
                f"Avg Pressure: {avg_press:.1f} hPa" if avg_press is not None else "Surface wind velocity"
            ),
            "accent": "#0EA5E9",
        },
    ]
    render_animated_kpi_cards(live_cards, height=162, columns=4)

    metric_meta = WEATHER_METRIC_CONFIG[selected_metric]
    metric_col = metric_meta["hourly_col"]
    if metric_col not in live_df.columns or live_df[metric_col].dropna().empty:
        metric_col = "temperature_c"

    col_geo, col_cond = st.columns([1.15, 1.0])
    with col_geo:
        st.markdown(f"#### Latest {selected_metric} Across Selected Cities")
        fig_live_map = _build_india_geo_map(
            live_df,
            color_col=metric_col,
            color_label=selected_metric,
            colorscale=metric_meta["colorscale"],
            height=380,
        )
        st.plotly_chart(fig_live_map, width="stretch")

    with col_cond:
        st.markdown("#### Weather Condition Mix")
        cond_counts = (
            live_df.assign(weather_condition=live_df["weather_condition"].fillna("Unknown"))
            .groupby("weather_condition", as_index=False)["city_name"]
            .count()
            .rename(columns={"city_name": "cities"})
            .sort_values("cities", ascending=False)
        )
        fig_cond = px.bar(
            cond_counts,
            x="weather_condition",
            y="cities",
            color="weather_condition",
            labels={"weather_condition": "Condition", "cities": "Cities"},
            color_discrete_sequence=list(BRIGHT_PALETTE),
        )
        apply_bright_motion_layout(fig_cond, height=380, showlegend=False)
        st.plotly_chart(fig_cond, width="stretch")

    st.markdown("#### Latest City Observations")
    display_cols = [
        "city_name",
        "state",
        "weather_condition",
        "temperature_c",
        "relative_humidity_pct",
        "precipitation_mm",
        "wind_speed_kmh",
        "wind_direction_deg",
        "surface_pressure_hpa",
        "observed_at",
        "data_type",
    ]
    existing_cols = [c for c in display_cols if c in live_df.columns]
    live_display = live_df[existing_cols].rename(
        columns={
            "city_name": "City",
            "state": "State / UT",
            "weather_condition": "Condition",
            "temperature_c": "Temp (°C)",
            "relative_humidity_pct": "Humidity (%)",
            "precipitation_mm": "Precip (mm)",
            "wind_speed_kmh": "Wind (km/h)",
            "wind_direction_deg": "Wind Dir (°)",
            "surface_pressure_hpa": "Pressure (hPa)",
            "observed_at": "Observed At (UTC)",
            "data_type": "Source Slice",
        }
    )
    st.dataframe(live_display, width="stretch", hide_index=True, height=340)
    _render_csv_export(
        live_display,
        label="Export Live Snapshot (CSV)",
        filename="dataflow_live_weather_snapshot.csv",
        key="export_live_csv",
    )


# ==============================================================================
# SECTION 3: HISTORICAL ANALYSIS
# ==============================================================================


def _render_historical_analysis_section(
    selected_cities: list[str],
    data_type: str,
    start_date: date | None,
    end_date: date | None,
) -> None:
    st.subheader("Historical Analysis & Archive vs Forecast Comparison")
    st.markdown(
        '<p class="section-caption">Powered by dbt <code>gold.mart_daily_temperature</code>: diurnal spreads, 7-day baselines, heat-stress flags, and archive/forecast deltas.</p>',
        unsafe_allow_html=True,
    )

    if not selected_cities:
        st.info("Select one or more cities in the sidebar to explore historical analytics.")
        return

    daily_temp_df = _cached_daily_temp_mart(tuple(selected_cities), data_type, start_date, end_date)
    hourly_df = _cached_hourly_enriched(tuple(selected_cities), data_type, start_date, end_date)
    all_slice_daily = _cached_daily_temp_mart(tuple(selected_cities), "all", start_date, end_date)

    if daily_temp_df.empty and hourly_df.empty:
        st.info("No historical records match the active filters.")
        return

    few_cities = len(selected_cities) <= 8
    show_legend = len(selected_cities) <= 18

    col_hist, col_band = st.columns(2)
    with col_hist:
        st.markdown("#### Historical vs Forecast Temperature Comparison")
        if not all_slice_daily.empty:
            slice_agg = (
                all_slice_daily.groupby(["observation_date", "data_type"], as_index=False)[
                    "avg_temperature_c"
                ]
                .mean()
                .round({"avg_temperature_c": 2})
            )
            fig_arch = px.line(
                slice_agg,
                x="observation_date",
                y="avg_temperature_c",
                color="data_type",
                markers=True,
                labels={
                    "observation_date": "Observation Date",
                    "avg_temperature_c": "Mean Temperature (°C)",
                    "data_type": "Dataset",
                },
                color_discrete_map={"archive": "#6366F1", "forecast": "#3B82F6"},
            )
            style_spline_area_traces(fig_arch, add_gradient_fill=True)
            apply_bright_motion_layout(fig_arch, height=370, showlegend=True)
            fig_arch.update_layout(legend_title_text="Endpoint")
            st.plotly_chart(fig_arch, width="stretch")

    with col_band:
        st.markdown("#### Temperature Range & 7-Day Moving Average")
        if not daily_temp_df.empty:
            city_focus = selected_cities[0]
            if len(selected_cities) > 1:
                city_focus = st.selectbox(
                    "Focus City for Min/Max Envelope",
                    options=sorted(daily_temp_df["city_name"].unique().tolist()),
                    key="hist_focus_city",
                )
            sub_df = daily_temp_df[daily_temp_df["city_name"] == city_focus].sort_values(
                "observation_date"
            )
            fig_env = go.Figure()
            fig_env.add_trace(
                go.Scatter(
                    x=sub_df["observation_date"],
                    y=sub_df["max_temperature_c"],
                    name="Daily Max (°C)",
                    line=dict(color="#F59E0B", width=1.8, shape="spline"),
                )
            )
            fig_env.add_trace(
                go.Scatter(
                    x=sub_df["observation_date"],
                    y=sub_df["min_temperature_c"],
                    name="Daily Min (°C)",
                    fill="tonexty",
                    fillcolor="rgba(59, 130, 246, 0.12)",
                    line=dict(color="#0EA5E9", width=1.8, shape="spline"),
                )
            )
            fig_env.add_trace(
                go.Scatter(
                    x=sub_df["observation_date"],
                    y=sub_df["temp_7d_moving_avg_c"],
                    name="7d Moving Avg (°C)",
                    line=dict(color="#1E40AF", width=2.8, dash="dot", shape="spline"),
                )
            )
            apply_bright_motion_layout(
                fig_env,
                height=340,
                showlegend=True,
                xaxis_title="Date",
                yaxis_title="Temperature (°C)",
            )
            fig_env.update_layout(legend_title_text="Band")
            st.plotly_chart(fig_env, width="stretch")

    col_delta, col_dist = st.columns(2)
    with col_delta:
        st.markdown("#### Day-over-Day Temperature Swing (°C)")
        if not daily_temp_df.empty:
            delta_df = daily_temp_df.dropna(subset=["day_over_day_temp_delta_c"]).copy()
            if not delta_df.empty:
                fig_delta = px.bar(
                    delta_df,
                    x="observation_date",
                    y="day_over_day_temp_delta_c",
                    color="city_name",
                    barmode="group",
                    labels={
                        "observation_date": "Date",
                        "day_over_day_temp_delta_c": "DoD Change (°C)",
                        "city_name": "City",
                    },
                    color_discrete_sequence=list(BRIGHT_PALETTE),
                )
                apply_bright_motion_layout(fig_delta, height=360, showlegend=show_legend)
                st.plotly_chart(fig_delta, width="stretch")
            else:
                st.info("Select 2+ consecutive days to inspect day-over-day temperature deltas.")

    with col_dist:
        st.markdown("#### Rainfall & Heat-Stress Distribution")
        if not hourly_df.empty:
            rain_dist_df = hourly_df[
                hourly_df["city_name"].isin(selected_cities[:15])
            ].copy()
            fig_rain_hist = px.histogram(
                rain_dist_df,
                x="precipitation_mm",
                color="city_name" if few_cities else None,
                nbins=24,
                labels={
                    "precipitation_mm": "Hourly Precipitation (mm)",
                    "count": "Hours",
                    "city_name": "City",
                },
                color_discrete_sequence=list(BRIGHT_PALETTE),
            )
            apply_bright_motion_layout(fig_rain_hist, height=360, showlegend=few_cities)
            st.plotly_chart(fig_rain_hist, width="stretch")

    st.markdown("#### Daily Temperature Mart Ledger")
    if not daily_temp_df.empty:
        st.dataframe(daily_temp_df, width="stretch", hide_index=True, height=310)
        _render_csv_export(
            daily_temp_df,
            label="Export Historical Daily Analysis (CSV)",
            filename="dataflow_historical_temperature_analysis.csv",
            key="export_historical_csv",
        )


# ==============================================================================
# SECTION 4: LOCATION COMPARISON
# ==============================================================================


def _render_location_comparison_section(
    selected_cities: list[str],
    data_type: str,
) -> None:
    st.subheader("Location Comparison")
    st.markdown(
        '<p class="section-caption">Multi-city leaderboard & wind/thermal benchmarking from dbt <code>gold.mart_location_comparison</code>.</p>',
        unsafe_allow_html=True,
    )

    if not selected_cities:
        st.info("Select one or more cities in the sidebar to compare locations.")
        return

    city_df = _cached_location_comparison(tuple(selected_cities), data_type)
    if city_df.empty:
        st.info("No location comparison records available for the active filter.")
        return

    col_bar, col_wind = st.columns(2)
    with col_bar:
        st.markdown("#### City Comparison — Temperature vs Humidity")
        ranked_temp = city_df.sort_values("avg_temperature_c", ascending=False)
        if len(ranked_temp) > 20:
            st.caption(f"Showing top 20 warmest cities out of {len(ranked_temp)} selected.")
            ranked_temp = ranked_temp.head(20)
        fig_city_bar = go.Figure(
            data=[
                go.Bar(
                    name="Avg Temp (°C)",
                    x=ranked_temp["city_name"],
                    y=ranked_temp["avg_temperature_c"],
                    marker_color="#3B82F6",
                ),
                go.Bar(
                    name="Max Temp (°C)",
                    x=ranked_temp["city_name"],
                    y=ranked_temp["max_temperature_c"],
                    marker_color="#F59E0B",
                ),
            ]
        )
        apply_bright_motion_layout(
            fig_city_bar,
            height=390,
            showlegend=True,
            xaxis_title="City",
            yaxis_title="Temperature (°C)",
        )
        fig_city_bar.update_layout(barmode="group", legend_title_text="Statistic")
        fig_city_bar.update_xaxes(tickangle=-25)
        st.plotly_chart(fig_city_bar, width="stretch")

    with col_wind:
        st.markdown("#### Wind Speed Analysis (Avg vs Peak Gust)")
        wind_df = city_df.sort_values("max_wind_speed_kmh", ascending=False)
        if len(wind_df) > 20:
            st.caption(f"Showing top 20 windiest cities out of {len(wind_df)} selected.")
            wind_df = wind_df.head(20)
        fig_wind = go.Figure(
            data=[
                go.Bar(
                    name="Avg Wind (km/h)",
                    x=wind_df["city_name"],
                    y=wind_df["avg_wind_speed_kmh"],
                    marker_color="#0EA5E9",
                ),
                go.Bar(
                    name="Max Wind (km/h)",
                    x=wind_df["city_name"],
                    y=wind_df["max_wind_speed_kmh"],
                    marker_color="#6366F1",
                ),
            ]
        )
        apply_bright_motion_layout(
            fig_wind,
            height=390,
            showlegend=True,
            xaxis_title="City",
            yaxis_title="Wind Speed (km/h)",
        )
        fig_wind.update_layout(barmode="group", legend_title_text="Wind Metric")
        fig_wind.update_xaxes(tickangle=-25)
        st.plotly_chart(fig_wind, width="stretch")

    col_scatter, col_rain = st.columns(2)
    with col_scatter:
        st.markdown("#### Climate Matrix (Temperature × Humidity × Rainfall)")
        fig_scatter = px.scatter(
            city_df,
            x="avg_temperature_c",
            y="avg_humidity_pct",
            size=city_df["total_precipitation_mm"].fillna(0.0).clip(lower=1.0),
            color="state" if len(city_df) > 15 else "city_name",
            text="city_name" if len(city_df) <= 15 else None,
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
            color_discrete_sequence=list(BRIGHT_PALETTE),
        )
        if len(city_df) <= 15:
            fig_scatter.update_traces(textposition="top center")
        apply_bright_motion_layout(fig_scatter, height=390, showlegend=len(city_df) <= 15)
        st.plotly_chart(fig_scatter, width="stretch")

    with col_rain:
        st.markdown("#### Cumulative Rainfall by City (mm)")
        rain_city = city_df.sort_values("total_precipitation_mm", ascending=False).head(20)
        fig_rain_city = px.bar(
            rain_city,
            x="city_name",
            y="total_precipitation_mm",
            color="total_precipitation_mm",
            color_continuous_scale="Blues",
            labels={"city_name": "City", "total_precipitation_mm": "Total Rainfall (mm)"},
        )
        apply_bright_motion_layout(fig_rain_city, height=390, showlegend=False)
        fig_rain_city.update_xaxes(tickangle=-25)
        st.plotly_chart(fig_rain_city, width="stretch")

    st.markdown("#### Location Benchmarking Table")
    st.dataframe(city_df, width="stretch", hide_index=True, height=340)
    _render_csv_export(
        city_df,
        label="Export Location Comparison (CSV)",
        filename="dataflow_location_comparison.csv",
        key="export_location_csv",
    )


# ==============================================================================
# SECTION 5: WEATHER TRENDS
# ==============================================================================


def _render_weather_trends_section(
    selected_cities: list[str],
    data_type: str,
    start_date: date | None,
    end_date: date | None,
) -> None:
    st.subheader("Weather Trends & Monthly Evolution")
    st.markdown(
        '<p class="section-caption">Hourly/daily dynamics combined with monthly climate rollups from dbt <code>gold.mart_monthly_weather_trends</code>.</p>',
        unsafe_allow_html=True,
    )

    if not selected_cities:
        st.info("Select one or more cities in the sidebar to inspect weather trends.")
        return

    hourly_df = _cached_hourly_enriched(tuple(selected_cities), data_type, start_date, end_date)
    daily_df = _cached_daily_trends(tuple(selected_cities), data_type, start_date, end_date)
    monthly_df = _cached_monthly_trends(tuple(selected_cities), data_type)

    if hourly_df.empty and daily_df.empty and monthly_df.empty:
        st.info("No trend data available for the active filters.")
        return

    few_cities = len(selected_cities) <= 6
    show_legend = len(selected_cities) <= 18

    col_temp, col_hum = st.columns(2)
    with col_temp:
        st.markdown("#### Temperature Trend Line Chart")
        granularity = st.radio(
            "Temperature Series",
            options=["Hourly (°C)", "Daily Avg & 7d Moving Avg (°C)"],
            horizontal=True,
            key="trends_temp_granularity",
        )
        if granularity == "Hourly (°C)" and not hourly_df.empty:
            fig_temp = px.line(
                hourly_df,
                x="observed_at",
                y="temperature_c",
                color="city_name",
                labels={
                    "observed_at": "Timestamp (UTC)",
                    "temperature_c": "Temperature (°C)",
                    "city_name": "City",
                },
                hover_data=["data_type", "relative_humidity_pct"],
                color_discrete_sequence=list(BRIGHT_PALETTE),
            )
        else:
            fig_temp = px.line(
                daily_df,
                x="observation_date",
                y="avg_temperature_c",
                color="city_name",
                markers=True,
                labels={
                    "observation_date": "Date",
                    "avg_temperature_c": "Avg Temp (°C)",
                    "city_name": "City",
                },
                hover_data=["min_temperature_c", "max_temperature_c", "temp_7d_moving_avg_c"],
                color_discrete_sequence=list(BRIGHT_PALETTE),
            )
        style_spline_area_traces(fig_temp, add_gradient_fill=few_cities)
        apply_bright_motion_layout(fig_temp, height=370, showlegend=show_legend)
        st.plotly_chart(fig_temp, width="stretch")

    with col_hum:
        st.markdown("#### Humidity Trend Chart")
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
                hover_data=["temperature_c", "wind_speed_kmh"],
                color_discrete_sequence=list(BRIGHT_PALETTE),
            )
            style_spline_area_traces(fig_hum, add_gradient_fill=False)
            apply_bright_motion_layout(fig_hum, height=418, showlegend=show_legend)
            st.plotly_chart(fig_hum, width="stretch")

    col_month_temp, col_month_rain = st.columns(2)
    with col_month_temp:
        st.markdown("#### Monthly Weather Trends — Mean Temperature")
        if not monthly_df.empty:
            m_plot = monthly_df.copy()
            m_plot["month_label"] = pd.to_datetime(m_plot["observation_month"]).dt.strftime("%Y-%m")
            fig_mtemp = px.line(
                m_plot,
                x="month_label",
                y="avg_temperature_c",
                color="city_name",
                markers=True,
                labels={
                    "month_label": "Month",
                    "avg_temperature_c": "Monthly Avg Temp (°C)",
                    "city_name": "City",
                },
                hover_data=["min_temperature_c", "max_temperature_c", "mom_temp_delta_c"],
                color_discrete_sequence=list(BRIGHT_PALETTE),
            )
            style_spline_area_traces(fig_mtemp, add_gradient_fill=few_cities)
            apply_bright_motion_layout(fig_mtemp, height=360, showlegend=show_legend)
            st.plotly_chart(fig_mtemp, width="stretch")
        else:
            st.info("No monthly trend rows available yet.")

    with col_month_rain:
        st.markdown("#### Monthly Rainfall & Rainy Days")
        if not monthly_df.empty:
            m_plot = monthly_df.copy()
            m_plot["month_label"] = pd.to_datetime(m_plot["observation_month"]).dt.strftime("%Y-%m")
            fig_mrain = px.bar(
                m_plot,
                x="month_label",
                y="total_precipitation_mm",
                color="city_name",
                barmode="group",
                labels={
                    "month_label": "Month",
                    "total_precipitation_mm": "Total Precipitation (mm)",
                    "city_name": "City",
                },
                hover_data=["rainy_days_count", "avg_humidity_pct"],
                color_discrete_sequence=list(BRIGHT_PALETTE),
            )
            apply_bright_motion_layout(fig_mrain, height=360, showlegend=show_legend)
            st.plotly_chart(fig_mrain, width="stretch")

    st.markdown("#### Interactive Time-Lapse Weather Evolution (Play / Pause)")
    timelapse_fig = build_timelapse_comparison_figure(
        hourly_df=hourly_df,
        daily_df=daily_df,
        selected_cities=selected_cities,
    )
    if timelapse_fig is not None:
        st.plotly_chart(timelapse_fig, width="stretch")
    else:
        st.info("Select a multi-day or multi-hour range to animate weather evolution.")

    if not monthly_df.empty:
        st.markdown("#### Monthly Weather Summary Table")
        st.dataframe(monthly_df, width="stretch", hide_index=True, height=280)
        _render_csv_export(
            monthly_df,
            label="Export Monthly Trends (CSV)",
            filename="dataflow_monthly_weather_trends.csv",
            key="export_monthly_csv",
        )


# ==============================================================================
# SECTION 6: DATA QUALITY
# ==============================================================================


def _render_data_quality_section() -> None:
    st.subheader("Data Quality & Validation Audits")
    st.markdown(
        '<p class="section-caption">Automated rule evaluation across Bronze, Silver, and Gold schemas logged in <code>monitoring.data_quality_results</code>.</p>',
        unsafe_allow_html=True,
    )

    dq_df = _cached_dq_results()
    status_overview = _cached_pipeline_status()

    total_checks = len(dq_df)
    pass_count = int((dq_df["status"] == "PASS").sum()) if not dq_df.empty else 0
    warn_count = int((dq_df["status"] == "WARN").sum()) if not dq_df.empty else 0
    fail_count = int((dq_df["status"] == "FAIL").sum()) if not dq_df.empty else 0
    failed_records_sum = int(dq_df["records_failed"].sum()) if not dq_df.empty else 0

    dq_badge_color = (
        "#10B981"
        if status_overview.data_quality_status == "PASS"
        else ("#F59E0B" if status_overview.data_quality_status in ("WARN", "NO_CHECKS") else "#EF4444")
    )

    dq_cards = [
        {
            "label": "Data Quality Status",
            "value": None,
            "display_text": status_overview.data_quality_status,
            "subtitle": f"Pass rate: {status_overview.dq_pass_rate:.1f}%",
            "accent": dq_badge_color,
            "pulse": True,
            "pulse_color": dq_badge_color,
        },
        {
            "label": "Total Audit Checks",
            "value": total_checks,
            "decimals": 0,
            "display_text": f"{total_checks:,}",
            "subtitle": "Silver, Gold & dbt checks",
            "accent": "#3B82F6",
        },
        {
            "label": "Passed Checks",
            "value": pass_count,
            "decimals": 0,
            "display_text": f"{pass_count:,}",
            "subtitle": "Zero validation violations",
            "accent": "#10B981",
        },
        {
            "label": "Warnings / Failures",
            "value": warn_count + fail_count,
            "decimals": 0,
            "display_text": f"{warn_count} WARN / {fail_count} FAIL",
            "subtitle": "Threshold or schema alerts",
            "accent": "#EF4444" if fail_count > 0 else ("#F59E0B" if warn_count > 0 else "#10B981"),
        },
        {
            "label": "Flagged Records",
            "value": failed_records_sum,
            "decimals": 0,
            "display_text": f"{failed_records_sum:,}",
            "subtitle": "Total rows failing DQ checks",
            "accent": "#0EA5E9",
        },
    ]
    render_animated_kpi_cards(dq_cards, height=162, columns=5)

    if dq_df.empty:
        st.info("No data quality results recorded yet. Run the ETL pipeline or Airflow DAG to generate audit logs.")
        return

    col_layer, col_check = st.columns(2)
    with col_layer:
        st.markdown("#### Audit Outcomes by Medallion Layer")
        layer_counts = (
            dq_df.groupby(["layer", "status"], as_index=False)["dq_id"]
            .count()
            .rename(columns={"dq_id": "checks"})
        )
        fig_layer = px.bar(
            layer_counts,
            x="layer",
            y="checks",
            color="status",
            color_discrete_map={"PASS": "#10B981", "WARN": "#F59E0B", "FAIL": "#EF4444"},
            labels={"layer": "Layer", "checks": "Check Count", "status": "Outcome"},
        )
        apply_bright_motion_layout(fig_layer, height=340, showlegend=True)
        fig_layer.update_layout(legend_title_text="Outcome")
        st.plotly_chart(fig_layer, width="stretch")

    with col_check:
        st.markdown("#### Checks by Rule Name")
        rule_counts = (
            dq_df.groupby(["check_name", "status"], as_index=False)["dq_id"]
            .count()
            .rename(columns={"dq_id": "executions"})
        )
        fig_rule = px.bar(
            rule_counts,
            x="check_name",
            y="executions",
            color="status",
            color_discrete_map={"PASS": "#10B981", "WARN": "#F59E0B", "FAIL": "#EF4444"},
            labels={"check_name": "Validation Rule", "executions": "Count", "status": "Outcome"},
        )
        apply_bright_motion_layout(fig_rule, height=340, showlegend=True)
        fig_rule.update_layout(legend_title_text="Outcome")
        fig_rule.update_xaxes(tickangle=-25)
        st.plotly_chart(fig_rule, width="stretch")

    st.markdown("#### Data Quality Audit Ledger")
    f1, f2 = st.columns(2)
    layer_opts = sorted(dq_df["layer"].dropna().unique().tolist())
    status_opts = sorted(dq_df["status"].dropna().unique().tolist())
    sel_layers = f1.multiselect("Filter Layer", options=layer_opts, default=layer_opts, key="dq_layer_filter")
    sel_statuses = f2.multiselect("Filter Outcome", options=status_opts, default=status_opts, key="dq_status_filter")

    filtered_dq = dq_df[
        dq_df["layer"].isin(sel_layers if sel_layers else layer_opts)
        & dq_df["status"].isin(sel_statuses if sel_statuses else status_opts)
    ]
    st.dataframe(filtered_dq, width="stretch", hide_index=True, height=330)
    _render_csv_export(
        filtered_dq,
        label="Export Data Quality Audits (CSV)",
        filename="dataflow_data_quality_results.csv",
        key="export_dq_csv",
    )


# ==============================================================================
# SECTION 7: PIPELINE MONITORING
# ==============================================================================


def _render_monitoring_section(kpis) -> None:
    st.subheader("Pipeline Monitoring & Telemetry")
    st.markdown(
        '<p class="section-caption">End-to-end Airflow orchestration health, ingestion throughput, Medallion lineage, and PostgreSQL run telemetry.</p>',
        unsafe_allow_html=True,
    )

    try:
        table_counts = _cached_table_counts()
    except Exception:
        table_counts = {}

    status_overview = _cached_pipeline_status()
    summary = _cached_monitoring_summary()
    dq_df = _cached_dq_results()
    dq_pass_count = int((dq_df["status"] == "PASS").sum()) if not dq_df.empty else 0
    dq_fail_count = int((dq_df["status"] == "FAIL").sum()) if not dq_df.empty else 0

    latest_str = _format_utc(kpis.latest_ingestion_time)
    render_data_lineage_flow(
        table_counts=table_counts,
        dq_pass_count=dq_pass_count,
        dq_fail_count=dq_fail_count,
        latest_ingestion_str=latest_str,
        height=232,
    )

    cur_status = status_overview.current_pipeline_status
    cur_color = (
        "#10B981"
        if cur_status == "SUCCESS"
        else ("#EF4444" if cur_status == "FAILED" else "#F59E0B")
    )
    dq_color = (
        "#10B981"
        if status_overview.data_quality_status == "PASS"
        else ("#F59E0B" if status_overview.data_quality_status in ("WARN", "NO_CHECKS") else "#EF4444")
    )
    freshness_status, lag_hours, sla_hours = compute_data_freshness_sla(
        kpis.latest_ingestion_time
    )
    freshness_color = (
        "#10B981"
        if freshness_status == "FRESH"
        else ("#F59E0B" if freshness_status == "NO_DATA" else "#EF4444")
    )
    freshness_display = (
        f"{freshness_status} ({lag_hours:.1f}h)"
        if lag_hours is not None
        else "NO_DATA"
    )

    ops_cards = [
        {
            "label": "Last Successful Execution",
            "value": None,
            "display_text": _format_utc(status_overview.last_successful_execution),
            "subtitle": "Latest completed pipeline run",
            "accent": "#10B981",
        },
        {
            "label": "Current Pipeline Status",
            "value": None,
            "display_text": cur_status,
            "subtitle": f"{summary.successful_runs:,} succeeded / {summary.total_executions:,} tasks",
            "accent": cur_color,
            "pulse": True,
            "pulse_color": cur_color,
        },
        {
            "label": "Total Records Ingested",
            "value": status_overview.total_records_ingested,
            "decimals": 0,
            "display_text": f"{status_overview.total_records_ingested:,}",
            "subtitle": "Cumulative loaded observations",
            "accent": "#3B82F6",
        },
        {
            "label": "Failed Executions",
            "value": status_overview.failed_pipeline_executions,
            "decimals": 0,
            "display_text": f"{status_overview.failed_pipeline_executions:,}",
            "subtitle": "Action required if > 0",
            "accent": "#EF4444" if status_overview.failed_pipeline_executions > 0 else "#10B981",
        },
        {
            "label": "Data Quality Status",
            "value": None,
            "display_text": f"{status_overview.data_quality_status} ({status_overview.dq_pass_rate:.0f}%)",
            "subtitle": f"{status_overview.dq_total_checks} logged checks",
            "accent": dq_color,
            "pulse": True,
            "pulse_color": dq_color,
        },
        {
            "label": "Data Freshness SLA",
            "value": None,
            "display_text": freshness_display,
            "subtitle": f"Target <= {sla_hours:.0f}h lag from Open-Meteo",
            "accent": freshness_color,
            "pulse": freshness_status == "FRESH",
            "pulse_color": freshness_color,
        },
    ]
    render_animated_kpi_cards(ops_cards, height=296, columns=3)

    exec_df = _cached_execution_history()
    runs_df = _cached_pipeline_runs()
    ingestion_df = _cached_ingestion_logs()

    col_exec_chart, col_dur_chart = st.columns(2)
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
                color_discrete_map={
                    "SUCCESS": "#10B981",
                    "FAILED": "#EF4444",
                    "STARTED": "#F59E0B",
                    "RUNNING": "#0EA5E9",
                },
                labels={"task_name": "Airflow / ETL Task", "executions": "Count", "status": "Status"},
            )
            apply_bright_motion_layout(fig_status, height=340, showlegend=True)
            fig_status.update_layout(legend_title_text="Status")
            fig_status.update_xaxes(tickangle=-25)
            st.plotly_chart(fig_status, width="stretch")

    with col_dur_chart:
        st.markdown("#### Mean Task Duration (Seconds)")
        if exec_df.empty:
            st.info("Duration metrics appear after task runs complete.")
        else:
            dur_df = (
                exec_df.groupby("task_name", as_index=False)["duration_seconds"]
                .mean()
                .round({"duration_seconds": 2})
                .sort_values("duration_seconds", ascending=False)
            )
            fig_dur = px.bar(
                dur_df,
                x="task_name",
                y="duration_seconds",
                color="duration_seconds",
                color_continuous_scale="Blues",
                labels={"task_name": "Task", "duration_seconds": "Avg Duration (s)"},
            )
            apply_bright_motion_layout(fig_dur, height=340, showlegend=False)
            fig_dur.update_xaxes(tickangle=-25)
            st.plotly_chart(fig_dur, width="stretch")

    st.markdown("#### Pipeline Execution History")
    if not exec_df.empty:
        status_filter = st.multiselect(
            "Filter by Execution Status",
            options=sorted(exec_df["status"].unique().tolist()),
            default=sorted(exec_df["status"].unique().tolist()),
            key="exec_status_filter",
        )
        filtered_exec = exec_df[exec_df["status"].isin(status_filter)] if status_filter else exec_df
        st.dataframe(filtered_exec, width="stretch", hide_index=True, height=300)
        _render_csv_export(
            filtered_exec,
            label="Export Execution History (CSV)",
            filename="dataflow_pipeline_execution_logs.csv",
            key="export_exec_csv",
        )

    if not runs_df.empty:
        with st.expander("Master Pipeline Runs (`public.pipeline_runs`)", expanded=False):
            st.dataframe(runs_df, width="stretch", hide_index=True, height=240)
            _render_csv_export(
                runs_df,
                label="Export Master Pipeline Runs (CSV)",
                filename="dataflow_master_pipeline_runs.csv",
                key="export_master_runs_csv",
            )

    if not ingestion_df.empty:
        with st.expander("Per-Location Ingestion Logs (`public.ingestion_logs`)", expanded=False):
            st.dataframe(ingestion_df, width="stretch", hide_index=True, height=260)
            _render_csv_export(
                ingestion_df,
                label="Export Ingestion Logs (CSV)",
                filename="dataflow_ingestion_logs.csv",
                key="export_ingestion_logs_csv",
            )


# ==============================================================================
# MAIN APPLICATION & SIDEBAR
# ==============================================================================


def main() -> None:
    if not check_connection(max_attempts=1, delay_seconds=0):
        st.error(
            "Unable to connect to the PostgreSQL warehouse. "
            "Verify `.env` settings and ensure the PostgreSQL service is running."
        )
        st.stop()

    kpis = _cached_overview()
    latest_str = _format_utc(kpis.latest_ingestion_time)
    render_hero_header(
        latest_ingestion_str=latest_str,
        pipeline_success_rate=kpis.pipeline_success_rate,
        total_cities=kpis.total_cities,
    )

    with st.sidebar:
        st.header("Analytics Filters")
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

        selected_metric = st.selectbox(
            "Weather Metric Filter",
            options=list(WEATHER_METRIC_CONFIG.keys()),
            index=0,
        )

        data_type = st.selectbox(
            "Endpoint Slice",
            options=["all", "forecast", "archive"],
            index=0,
        )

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
        st.caption("Backed by PostgreSQL & dbt Gold marts (no live weather API calls).")
        try:
            counts = _cached_table_counts()
            for table_name, cnt in counts.items():
                st.caption(f"`{table_name}`: **{cnt:,}**")
        except Exception as exc:
            st.caption(f"Counts unavailable: {exc}")

    (
        tab_overview,
        tab_live,
        tab_historical,
        tab_locations,
        tab_trends,
        tab_quality,
        tab_monitoring,
    ) = st.tabs(
        [
            "Overview",
            "Live Weather",
            "Historical Analysis",
            "Location Comparison",
            "Weather Trends",
            "Data Quality",
            "Pipeline Monitoring",
        ]
    )

    with tab_overview:
        _render_overview_section(
            selected_cities=selected_cities,
            data_type=data_type,
            start_date=start_date_val,
            end_date=end_date_val,
            selected_metric=selected_metric,
        )

    with tab_live:
        _render_live_weather_section(
            selected_cities=selected_cities,
            selected_metric=selected_metric,
        )

    with tab_historical:
        _render_historical_analysis_section(
            selected_cities=selected_cities,
            data_type=data_type,
            start_date=start_date_val,
            end_date=end_date_val,
        )

    with tab_locations:
        _render_location_comparison_section(
            selected_cities=selected_cities,
            data_type=data_type,
        )

    with tab_trends:
        _render_weather_trends_section(
            selected_cities=selected_cities,
            data_type=data_type,
            start_date=start_date_val,
            end_date=end_date_val,
        )

    with tab_quality:
        _render_data_quality_section()

    with tab_monitoring:
        _render_monitoring_section(kpis)


if __name__ == "__main__":
    main()
