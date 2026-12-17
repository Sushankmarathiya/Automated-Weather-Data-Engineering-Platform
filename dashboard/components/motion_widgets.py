"""Motion-driven UI components, animated SVG lineage, and Plotly wrappers for DATAFLOW."""

from __future__ import annotations

import html
import json
from typing import Any

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
import streamlit.components.v1 as components

from dashboard.styles import BRIGHT_PALETTE


def _hex_to_rgba(hex_color: str, alpha: float) -> str:
    cleaned = hex_color.lstrip("#")
    if len(cleaned) != 6:
        return f"rgba(59, 130, 246, {alpha})"
    r = int(cleaned[0:2], 16)
    g = int(cleaned[2:4], 16)
    b = int(cleaned[4:6], 16)
    return f"rgba({r}, {g}, {b}, {alpha})"


def render_hero_header(
    latest_ingestion_str: str,
    pipeline_success_rate: float,
    total_cities: int,
) -> None:
    """Render the bright frosted-glass hero header with live Airflow & telemetry beacons."""
    if pipeline_success_rate >= 90.0:
        dag_dot_cls = "mint"
        dag_label = f"Airflow DAG Healthy ({pipeline_success_rate:.1f}%)"
    elif pipeline_success_rate > 0.0:
        dag_dot_cls = "amber"
        dag_label = f"Airflow DAG Degraded ({pipeline_success_rate:.1f}%)"
    else:
        dag_dot_cls = "sky"
        dag_label = "Airflow DAG Ready"

    safe_ingestion = html.escape(latest_ingestion_str)
    safe_dag_label = html.escape(dag_label)

    st.markdown(
        f"""
        <div class="df-hero">
            <div>
                <div class="df-hero-badge">
                    <span class="df-pulse-dot sky"></span>
                    DATAFLOW • WEATHER INTELLIGENCE PLATFORM
                </div>
                <h1 class="df-hero-title">DataFlow – Weather Intelligence Platform</h1>
                <p class="df-hero-subtitle">
                    PostgreSQL &amp; dbt Core weather analytics across {total_cities:,} Indian cities •
                    Bronze → Silver → Gold → Telemetry
                </p>
            </div>
            <div class="df-telemetry-pills">
                <div class="df-status-pill" title="Latest Bronze extraction timestamp">
                    <span class="df-pulse-dot sky"></span>
                    <span>Last Ingest: {safe_ingestion}</span>
                </div>
                <div class="df-status-pill" title="Airflow weather_data_pipeline execution health">
                    <span class="df-pulse-dot {dag_dot_cls}"></span>
                    <span>{safe_dag_label}</span>
                </div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_animated_kpi_cards(
    cards: list[dict[str, Any]],
    height: int = 162,
    columns: int | None = None,
) -> None:
    """Render frosted-white KPI cards with staggered slide-up reveals and JS count-up."""
    if not cards:
        return

    card_blocks: list[str] = []
    for idx, card in enumerate(cards):
        label = html.escape(str(card.get("label", "")))
        subtitle = html.escape(str(card.get("subtitle", "")))
        accent = html.escape(str(card.get("accent", "#3B82F6")))
        pulse = bool(card.get("pulse", False))
        pulse_color = html.escape(str(card.get("pulse_color", "#10B981")))
        delay_ms = idx * 75

        is_numeric = card.get("value") is not None
        if is_numeric:
            target_val = float(card["value"])
            decimals = int(card.get("decimals", 0))
            prefix = html.escape(str(card.get("prefix", "")))
            suffix = html.escape(str(card.get("suffix", "")))
            initial_display = html.escape(str(card.get("display_text", "0")))
            value_html = (
                f'<div class="kpi-value" data-countup="true" '
                f'data-target="{target_val}" data-decimals="{decimals}" '
                f'data-prefix="{prefix}" data-suffix="{suffix}">{initial_display}</div>'
            )
        else:
            display_text = html.escape(str(card.get("display_text", "N/A")))
            value_html = f'<div class="kpi-value kpi-value-text">{display_text}</div>'

        beacon_html = (
            f'<span class="beacon" style="--beacon:{pulse_color}"></span>'
            if pulse
            else ""
        )

        card_blocks.append(
            f"""
            <div class="kpi-card" style="--delay:{delay_ms}ms; --accent:{accent};">
                <div class="sheen"></div>
                <div class="kpi-top">
                    <span class="kpi-label">{label}</span>
                    {beacon_html}
                </div>
                {value_html}
                <div class="kpi-sub">{subtitle}</div>
            </div>
            """
        )

    grid_cols = columns if columns is not None and columns > 0 else len(cards)
    rendered_html = f"""
    <!DOCTYPE html>
    <html>
    <head>
    <meta charset="utf-8" />
    <style>
        * {{
            box-sizing: border-box;
            margin: 0;
            padding: 0;
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
        }}
        html, body {{
            background: transparent;
            overflow-x: hidden;
            overflow-y: auto;
        }}
        @keyframes cardSlideUp {{
            0% {{
                opacity: 0;
                transform: translateY(18px) scale(0.985);
            }}
            100% {{
                opacity: 1;
                transform: translateY(0) scale(1);
            }}
        }}
        @keyframes pulseRing {{
            0% {{ transform: scale(0.85); opacity: 0.85; }}
            70% {{ transform: scale(2.25); opacity: 0; }}
            100% {{ transform: scale(2.25); opacity: 0; }}
        }}
        .kpi-grid {{
            display: grid;
            grid-template-columns: repeat({grid_cols}, minmax(0, 1fr));
            gap: 14px;
            padding: 6px 4px 14px 4px;
        }}
        @media (max-width: 960px) {{
            .kpi-grid {{
                grid-template-columns: repeat(2, minmax(0, 1fr));
            }}
        }}
        .kpi-card {{
            position: relative;
            overflow: hidden;
            background: rgba(255, 255, 255, 0.88);
            backdrop-filter: blur(12px);
            -webkit-backdrop-filter: blur(12px);
            border: 1px solid #E2E8F0;
            border-top: 3px solid var(--accent);
            border-radius: 15px;
            padding: 16px 18px 14px 18px;
            box-shadow: 0 4px 14px rgba(15, 23, 42, 0.045);
            animation: cardSlideUp 0.5s cubic-bezier(0.22, 1, 0.36, 1) var(--delay) both;
            transition: transform 0.26s cubic-bezier(0.22, 1, 0.36, 1),
                        box-shadow 0.26s cubic-bezier(0.22, 1, 0.36, 1),
                        border-color 0.26s ease;
        }}
        .kpi-card:hover {{
            transform: translateY(-4px);
            border-color: #93C5FD;
            box-shadow: 0 14px 28px -10px rgba(59, 130, 246, 0.25), 0 4px 10px rgba(15, 23, 42, 0.05);
        }}
        .sheen {{
            position: absolute;
            top: 0;
            left: -130%;
            width: 55%;
            height: 100%;
            background: linear-gradient(
                105deg,
                rgba(255, 255, 255, 0) 0%,
                rgba(59, 130, 246, 0.08) 45%,
                rgba(255, 255, 255, 0.55) 55%,
                rgba(255, 255, 255, 0) 100%
            );
            transform: skewX(-18deg);
            pointer-events: none;
            transition: left 0.65s cubic-bezier(0.22, 1, 0.36, 1);
        }}
        .kpi-card:hover .sheen {{
            left: 145%;
        }}
        .kpi-top {{
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 8px;
            margin-bottom: 8px;
        }}
        .kpi-label {{
            font-size: 0.78rem;
            font-weight: 600;
            text-transform: uppercase;
            letter-spacing: 0.045em;
            color: #475569;
        }}
        .beacon {{
            position: relative;
            display: inline-block;
            width: 9px;
            height: 9px;
            border-radius: 999px;
            background: var(--beacon);
            flex-shrink: 0;
        }}
        .beacon::after {{
            content: "";
            position: absolute;
            inset: 0;
            border-radius: 999px;
            background: var(--beacon);
            opacity: 0.5;
            animation: pulseRing 2s cubic-bezier(0.24, 0, 0.38, 1) infinite;
        }}
        .kpi-value {{
            font-size: clamp(1.35rem, 2vw, 1.82rem);
            font-weight: 800;
            color: #0F172A;
            line-height: 1.18;
            margin-bottom: 6px;
            font-variant-numeric: tabular-nums;
        }}
        .kpi-value-text {{
            font-size: clamp(1.0rem, 1.45vw, 1.24rem);
            padding-top: 4px;
            padding-bottom: 2px;
        }}
        .kpi-sub {{
            font-size: 0.78rem;
            color: #64748B;
            white-space: nowrap;
            overflow: hidden;
            text-overflow: ellipsis;
        }}
        @media (prefers-reduced-motion: reduce) {{
            .kpi-card {{ animation: none !important; }}
            .beacon::after {{ animation: none !important; opacity: 0 !important; }}
            .sheen {{ display: none; }}
        }}
    </style>
    </head>
    <body>
        <div class="kpi-grid">
            {"".join(card_blocks)}
        </div>
        <script>
            (function () {{
                const reduced = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
                const els = document.querySelectorAll('[data-countup="true"]');
                const formatVal = (val, decimals, prefix, suffix) => {{
                    const formatted = val.toLocaleString("en-US", {{
                        minimumFractionDigits: decimals,
                        maximumFractionDigits: decimals
                    }});
                    return prefix + formatted + suffix;
                }};
                els.forEach((el, idx) => {{
                    const target = parseFloat(el.dataset.target || "0");
                    const decimals = parseInt(el.dataset.decimals || "0", 10);
                    const prefix = el.dataset.prefix || "";
                    const suffix = el.dataset.suffix || "";
                    if (reduced) {{
                        el.textContent = formatVal(target, decimals, prefix, suffix);
                        return;
                    }}
                    const duration = 760;
                    const startDelay = idx * 65;
                    let startTs = null;
                    const step = (ts) => {{
                        if (startTs === null) startTs = ts;
                        const elapsed = ts - startTs - startDelay;
                        if (elapsed < 0) {{
                            el.textContent = formatVal(0, decimals, prefix, suffix);
                            requestAnimationFrame(step);
                            return;
                        }}
                        const progress = Math.min(elapsed / duration, 1);
                        const eased = 1 - Math.pow(1 - progress, 3);
                        el.textContent = formatVal(target * eased, decimals, prefix, suffix);
                        if (progress < 1) {{
                            requestAnimationFrame(step);
                        }} else {{
                            el.textContent = formatVal(target, decimals, prefix, suffix);
                        }}
                    }};
                    requestAnimationFrame(step);
                }});
            }})();
        </script>
    </body>
    </html>
    """
    components.html(rendered_html, height=height, scrolling=False)


def render_data_lineage_flow(
    table_counts: dict[str, int],
    dq_pass_count: int,
    dq_fail_count: int,
    latest_ingestion_str: str,
    height: int = 232,
) -> None:
    """Render an interactive SVG/CSS animated Bronze -> Silver -> Gold data lineage banner."""
    bronze_cnt = int(table_counts.get("bronze.raw_weather_data", 0))
    silver_cnt = int(table_counts.get("silver.stg_weather", 0))
    fact_cnt = int(table_counts.get("gold.fact_weather", 0))
    summary_cnt = int(table_counts.get("gold.daily_weather_summary", 0))
    city_cnt = int(table_counts.get("gold.dim_city", 0))

    dq_badge_color = "#10B981" if dq_fail_count == 0 else "#EF4444"
    dq_badge_text = (
        f"{dq_pass_count} Passed" if dq_fail_count == 0 else f"{dq_fail_count} Failed"
    )

    nodes = [
        {
            "id": "api",
            "title": "Open-Meteo API",
            "sub": f"{city_cnt:,} Indian Cities",
            "pill": "Source",
            "pill_bg": "#EFF6FF",
            "pill_fg": "#1D4ED8",
            "dot": "#0EA5E9",
            "tooltip": f"Forecast & Archive endpoints • Latest ingest: {latest_ingestion_str}",
        },
        {
            "id": "bronze",
            "title": "Bronze Layer",
            "sub": f"{bronze_cnt:,} Raw JSONs",
            "pill": "Raw",
            "pill_bg": "#FEF3C7",
            "pill_fg": "#B45309",
            "dot": "#F59E0B",
            "tooltip": f"bronze.raw_weather_data: {bronze_cnt:,} immutable payloads",
        },
        {
            "id": "silver",
            "title": "Silver Layer",
            "sub": f"{silver_cnt:,} Clean Rows",
            "pill": "Cleaned",
            "pill_bg": "#E0F2FE",
            "pill_fg": "#0369A1",
            "dot": "#0EA5E9",
            "tooltip": f"silver.stg_weather: {silver_cnt:,} deduplicated UTC records",
        },
        {
            "id": "gold",
            "title": "Gold (dbt Marts)",
            "sub": f"{fact_cnt:,} Fact Rows",
            "pill": "Marts",
            "pill_bg": "#ECFDF5",
            "pill_fg": "#047857",
            "dot": "#10B981",
            "tooltip": f"gold.fact_weather: {fact_cnt:,} rows • daily_summary: {summary_cnt:,} rows",
        },
        {
            "id": "dash",
            "title": "Dashboard & DQ",
            "sub": dq_badge_text,
            "pill": "Live UI",
            "pill_bg": "#EFF6FF",
            "pill_fg": "#1D4ED8",
            "dot": dq_badge_color,
            "tooltip": f"Data Quality Audits: {dq_pass_count} PASS / {dq_fail_count} FAIL",
        },
    ]

    node_markup: list[str] = []
    for idx, node in enumerate(nodes):
        if idx > 0:
            node_markup.append(
                f"""
                <div class="connector" aria-hidden="true">
                    <svg viewBox="0 0 76 28" width="76" height="28">
                        <defs>
                            <linearGradient id="flowGrad{idx}" x1="0%" y1="0%" x2="100%" y2="0%">
                                <stop offset="0%" stop-color="#3B82F6" stop-opacity="0.35"/>
                                <stop offset="50%" stop-color="#0EA5E9" stop-opacity="0.95"/>
                                <stop offset="100%" stop-color="#10B981" stop-opacity="0.45"/>
                            </linearGradient>
                        </defs>
                        <line x1="2" y1="14" x2="68" y2="14" stroke="#E2E8F0" stroke-width="2.5" stroke-linecap="round"/>
                        <line x1="2" y1="14" x2="68" y2="14" class="flow-dash" stroke="url(#flowGrad{idx})" stroke-width="2.6" stroke-linecap="round"/>
                        <polygon points="65,9 75,14 65,19" fill="#0EA5E9"/>
                        <circle r="3.4" fill="#3B82F6" class="packet">
                            <animateMotion dur="2.1s" repeatCount="indefinite" begin="{idx * 0.28:.2f}s" path="M 2 14 L 68 14" />
                        </circle>
                    </svg>
                </div>
                """
            )
        node_markup.append(
            f"""
            <div class="stage-card" style="--delay:{idx * 70}ms;">
                <div class="stage-top">
                    <span class="stage-pill" style="background:{node['pill_bg']}; color:{node['pill_fg']};">{html.escape(node['pill'])}</span>
                    <span class="stage-dot" style="--dot:{node['dot']}"></span>
                </div>
                <div class="stage-title">{html.escape(node['title'])}</div>
                <div class="stage-sub">{html.escape(node['sub'])}</div>
                <div class="stage-tooltip">{html.escape(node['tooltip'])}</div>
            </div>
            """
        )

    lineage_html = f"""
    <!DOCTYPE html>
    <html>
    <head>
    <meta charset="utf-8" />
    <style>
        * {{
            box-sizing: border-box;
            margin: 0;
            padding: 0;
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
        }}
        html, body {{
            background: transparent;
            overflow: visible;
        }}
        @keyframes cardSlideUp {{
            0% {{ opacity: 0; transform: translateY(14px); }}
            100% {{ opacity: 1; transform: translateY(0); }}
        }}
        @keyframes dashFlow {{
            from {{ stroke-dashoffset: 36; }}
            to {{ stroke-dashoffset: 0; }}
        }}
        @keyframes pulseRing {{
            0% {{ transform: scale(0.85); opacity: 0.85; }}
            70% {{ transform: scale(2.15); opacity: 0; }}
            100% {{ transform: scale(2.15); opacity: 0; }}
        }}
        .lineage-wrap {{
            background: linear-gradient(135deg, rgba(255,255,255,0.94) 0%, rgba(248,250,252,0.92) 100%);
            backdrop-filter: blur(12px);
            border: 1px solid #E2E8F0;
            border-radius: 18px;
            padding: 18px 20px 22px 20px;
            box-shadow: 0 6px 22px -8px rgba(59, 130, 246, 0.14);
        }}
        .lineage-head {{
            display: flex;
            align-items: center;
            justify-content: space-between;
            margin-bottom: 14px;
        }}
        .lineage-title {{
            font-size: 0.85rem;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.06em;
            color: #0F172A;
        }}
        .lineage-hint {{
            font-size: 0.78rem;
            color: #64748B;
        }}
        .lineage-row {{
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 4px;
        }}
        .stage-card {{
            position: relative;
            flex: 1 1 0;
            min-width: 120px;
            background: #FFFFFF;
            border: 1px solid #E2E8F0;
            border-radius: 14px;
            padding: 12px 14px;
            box-shadow: 0 3px 10px rgba(15, 23, 42, 0.035);
            animation: cardSlideUp 0.45s cubic-bezier(0.22, 1, 0.36, 1) var(--delay) both;
            transition: transform 0.24s cubic-bezier(0.22, 1, 0.36, 1),
                        border-color 0.24s ease,
                        box-shadow 0.24s ease;
            cursor: default;
        }}
        .stage-card:hover {{
            transform: translateY(-4px);
            border-color: #60A5FA;
            box-shadow: 0 12px 24px -10px rgba(59, 130, 246, 0.28);
            z-index: 10;
        }}
        .stage-top {{
            display: flex;
            align-items: center;
            justify-content: space-between;
            margin-bottom: 8px;
        }}
        .stage-pill {{
            font-size: 0.68rem;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            padding: 2px 8px;
            border-radius: 999px;
        }}
        .stage-dot {{
            position: relative;
            width: 8px;
            height: 8px;
            border-radius: 999px;
            background: var(--dot);
        }}
        .stage-dot::after {{
            content: "";
            position: absolute;
            inset: 0;
            border-radius: 999px;
            background: var(--dot);
            opacity: 0.5;
            animation: pulseRing 2.2s infinite;
        }}
        .stage-title {{
            font-size: 0.92rem;
            font-weight: 700;
            color: #0F172A;
            margin-bottom: 3px;
        }}
        .stage-sub {{
            font-size: 0.80rem;
            font-weight: 600;
            color: #475569;
            font-variant-numeric: tabular-nums;
        }}
        .stage-tooltip {{
            position: absolute;
            left: 50%;
            top: calc(100% + 10px);
            transform: translateX(-50%) translateY(4px);
            width: max-content;
            max-width: 240px;
            background: #0F172A;
            color: #FFFFFF;
            font-size: 0.74rem;
            line-height: 1.35;
            padding: 7px 10px;
            border-radius: 8px;
            box-shadow: 0 10px 24px rgba(15, 23, 42, 0.22);
            opacity: 0;
            pointer-events: none;
            transition: opacity 0.2s ease, transform 0.2s ease;
            z-index: 20;
        }}
        .stage-card:hover .stage-tooltip {{
            opacity: 1;
            transform: translateX(-50%) translateY(0);
        }}
        .connector {{
            flex: 0 0 auto;
            display: flex;
            align-items: center;
        }}
        .flow-dash {{
            stroke-dasharray: 8 6;
            animation: dashFlow 1.15s linear infinite;
        }}
        @media (max-width: 900px) {{
            .lineage-row {{ flex-wrap: wrap; gap: 10px; }}
            .connector {{ display: none; }}
        }}
        @media (prefers-reduced-motion: reduce) {{
            .stage-card {{ animation: none !important; }}
            .stage-dot::after {{ animation: none !important; opacity: 0 !important; }}
            .flow-dash {{ animation: none !important; }}
            .packet {{ display: none; }}
        }}
    </style>
    </head>
    <body>
        <div class="lineage-wrap">
            <div class="lineage-head">
                <span class="lineage-title">Live Medallion Data Lineage Flow</span>
                <span class="lineage-hint">Hover any stage to inspect live PostgreSQL counts &amp; quality status</span>
            </div>
            <div class="lineage-row">
                {"".join(node_markup)}
            </div>
        </div>
    </body>
    </html>
    """
    components.html(lineage_html, height=height, scrolling=False)


def apply_bright_motion_layout(
    fig: go.Figure,
    *,
    height: int = 380,
    showlegend: bool = True,
    margin: dict[str, int] | None = None,
    xaxis_title: str | None = None,
    yaxis_title: str | None = None,
) -> go.Figure:
    """Apply bright white Plotly styling, soft gridlines, floating tooltips, and smooth transitions."""
    layout_kwargs: dict[str, Any] = {
        "template": "plotly_white",
        "height": height,
        "paper_bgcolor": "rgba(0,0,0,0)",
        "plot_bgcolor": "rgba(0,0,0,0)",
        "showlegend": showlegend,
        "margin": margin or {"t": 22, "b": 24, "l": 16, "r": 16},
        "font": {
            "family": "Inter, -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif",
            "color": "#0F172A",
            "size": 12,
        },
        "legend": {
            "title_text": "City" if showlegend else "",
            "bgcolor": "rgba(255,255,255,0.82)",
            "bordercolor": "#E2E8F0",
            "borderwidth": 1,
            "font": {"color": "#334155", "size": 11},
        },
        "hoverlabel": {
            "bgcolor": "rgba(255, 255, 255, 0.96)",
            "bordercolor": "#93C5FD",
            "font": {"color": "#0F172A", "size": 12},
        },
        "transition": {"duration": 600, "easing": "cubic-in-out"},
        "colorway": list(BRIGHT_PALETTE),
    }
    if xaxis_title is not None:
        layout_kwargs["xaxis_title"] = xaxis_title
    if yaxis_title is not None:
        layout_kwargs["yaxis_title"] = yaxis_title

    fig.update_layout(**layout_kwargs)
    fig.update_xaxes(
        showgrid=True,
        gridcolor="#F1F5F9",
        linecolor="#E2E8F0",
        tickfont={"color": "#475569"},
        title_font={"color": "#334155"},
    )
    fig.update_yaxes(
        showgrid=True,
        gridcolor="#F1F5F9",
        zerolinecolor="#E2E8F0",
        tickfont={"color": "#475569"},
        title_font={"color": "#334155"},
    )
    return fig


def style_spline_area_traces(
    fig: go.Figure,
    *,
    add_gradient_fill: bool = False,
) -> go.Figure:
    """Apply smooth spline interpolation and optional soft translucent area fills."""
    for idx, trace in enumerate(fig.data):
        if getattr(trace, "type", None) != "scatter":
            continue
        color_hex = BRIGHT_PALETTE[idx % len(BRIGHT_PALETTE)]
        line_cfg = dict(shape="spline", smoothing=0.85, width=2.4)
        update_kwargs: dict[str, Any] = {"line": line_cfg}
        if add_gradient_fill:
            update_kwargs["fill"] = "tozeroy"
            update_kwargs["fillcolor"] = _hex_to_rgba(color_hex, 0.11)
        trace.update(**update_kwargs)
    return fig


def build_timelapse_comparison_figure(
    hourly_df: pd.DataFrame,
    daily_df: pd.DataFrame,
    selected_cities: list[str],
) -> go.Figure | None:
    """Build a Play/Pause time-lapse scatter evolution across dates or recent hours."""
    if not daily_df.empty and daily_df["observation_date"].nunique() > 1:
        frame_df = daily_df.copy()
        frame_df["time_frame"] = pd.to_datetime(frame_df["observation_date"]).dt.strftime("%Y-%m-%d")
        frame_df = frame_df.sort_values(["time_frame", "city_name"])
        x_col = "avg_temperature_c"
        y_col = "avg_humidity_pct"
        size_series = frame_df["avg_wind_speed_kmh"].fillna(2.0).clip(lower=2.0)
        x_label = "Avg Temperature (°C)"
        y_label = "Avg Humidity (%)"
        hover_cols = ["state", "total_precipitation_mm", "avg_wind_speed_kmh"]
    elif not hourly_df.empty and hourly_df["observed_at"].nunique() > 1:
        frame_df = hourly_df.copy()
        frame_df["observed_at_dt"] = pd.to_datetime(frame_df["observed_at"], utc=True)
        latest_times = sorted(frame_df["observed_at_dt"].unique())[-36:]
        frame_df = frame_df[frame_df["observed_at_dt"].isin(latest_times)].copy()
        frame_df["time_frame"] = frame_df["observed_at_dt"].dt.strftime("%m-%d %H:%M UTC")
        frame_df = frame_df.sort_values(["observed_at_dt", "city_name"])
        x_col = "temperature_c"
        y_col = "relative_humidity_pct"
        size_series = frame_df["wind_speed_kmh"].fillna(2.0).clip(lower=2.0)
        x_label = "Temperature (°C)"
        y_label = "Relative Humidity (%)"
        hover_cols = ["state", "precipitation_mm", "wind_speed_kmh"]
    else:
        return None

    frame_df = frame_df.dropna(subset=[x_col, y_col]).copy()
    frame_df = frame_df.drop_duplicates(subset=["time_frame", "city_name"], keep="last")
    if frame_df.empty:
        return None

    frame_df["_bubble_size"] = size_series.loc[frame_df.index]
    x_min = float(frame_df[x_col].min()) - 2.0
    x_max = float(frame_df[x_col].max()) + 2.0
    y_min = max(0.0, float(frame_df[y_col].min()) - 5.0)
    y_max = min(105.0, float(frame_df[y_col].max()) + 5.0)

    color_col = "state" if len(selected_cities) > 20 and "state" in frame_df.columns else "city_name"
    text_col = "city_name" if len(selected_cities) <= 15 else None

    fig = px.scatter(
        frame_df,
        x=x_col,
        y=y_col,
        size="_bubble_size",
        size_max=34,
        color=color_col,
        text=text_col,
        hover_name="city_name",
        hover_data=hover_cols,
        animation_frame="time_frame",
        animation_group="city_name",
        range_x=[x_min, x_max],
        range_y=[y_min, y_max],
        labels={
            x_col: x_label,
            y_col: y_label,
            "city_name": "City",
            "state": "State / UT",
            "time_frame": "Timestamp",
        },
        color_discrete_sequence=list(BRIGHT_PALETTE),
    )

    if text_col:
        fig.update_traces(textposition="top center")

    apply_bright_motion_layout(
        fig,
        height=440,
        showlegend=len(selected_cities) <= 15,
        margin={"t": 24, "b": 60, "l": 16, "r": 16},
    )

    # Configure Play/Pause animation speed and bright slider styling
    if fig.layout.updatemenus:
        for menu in fig.layout.updatemenus:
            menu.bgcolor = "#FFFFFF"
            menu.bordercolor = "#CBD5E1"
            menu.font = {"color": "#0F172A", "size": 12}
            for btn in menu.buttons:
                if hasattr(btn, "args") and isinstance(btn.args, list) and len(btn.args) > 1:
                    if isinstance(btn.args[1], dict) and "frame" in btn.args[1]:
                        btn.args[1]["frame"]["duration"] = 700
                        btn.args[1]["transition"] = {"duration": 500, "easing": "cubic-in-out"}

    if fig.layout.sliders:
        for slider in fig.layout.sliders:
            slider.bgcolor = "#F8FAFC"
            slider.bordercolor = "#E2E8F0"
            slider.font = {"color": "#475569", "size": 11}
            slider.currentvalue = {"prefix": "Frame: ", "font": {"color": "#0F172A", "size": 12}}

    return fig
