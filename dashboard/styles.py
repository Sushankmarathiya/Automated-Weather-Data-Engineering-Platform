"""Bright minimalist theme & motion choreography CSS for the DATAFLOW dashboard."""

from __future__ import annotations

import streamlit as st

BRIGHT_PALETTE: tuple[str, ...] = (
    "#3B82F6",  # Sky Blue
    "#0EA5E9",  # Cerulean
    "#10B981",  # Mint Green
    "#6366F1",  # Soft Indigo
    "#F59E0B",  # Warm Amber
    "#06B6D4",  # Cyan
    "#EC4899",  # Rose
    "#8B5CF6",  # Violet
    "#14B8A6",  # Teal
    "#F97316",  # Soft Orange
)

MOTION_CSS = """
<style>
    :root {
        --df-bg: #FFFFFF;
        --df-bg-soft: #F8FAFC;
        --df-surface: rgba(255, 255, 255, 0.88);
        --df-border: #E2E8F0;
        --df-border-hover: #93C5FD;
        --df-accent: #3B82F6;
        --df-accent-alt: #0EA5E9;
        --df-mint: #10B981;
        --df-amber: #F59E0B;
        --df-coral: #EF4444;
        --df-text: #0F172A;
        --df-muted: #475569;
    }

    /* ---- Keyframe Choreography ---- */
    @keyframes cardSlideUp {
        0% {
            opacity: 0;
            transform: translateY(18px) scale(0.985);
        }
        100% {
            opacity: 1;
            transform: translateY(0) scale(1);
        }
    }

    @keyframes pulseRing {
        0% {
            transform: scale(0.85);
            opacity: 0.85;
        }
        70% {
            transform: scale(2.15);
            opacity: 0;
        }
        100% {
            transform: scale(2.15);
            opacity: 0;
        }
    }

    @keyframes sheenSweep {
        0% {
            transform: translateX(-120%) skewX(-18deg);
        }
        100% {
            transform: translateX(220%) skewX(-18deg);
        }
    }

    /* ---- Global Bright & Airy Surface Overrides ---- */
    html, body, [data-testid="stAppViewContainer"], .stApp {
        background: linear-gradient(180deg, #FFFFFF 0%, #F8FAFC 100%) !important;
        color: var(--df-text) !important;
    }

    [data-testid="stHeader"] {
        background: rgba(255, 255, 255, 0.85) !important;
        backdrop-filter: blur(12px);
        -webkit-backdrop-filter: blur(12px);
        border-bottom: 1px solid #F1F5F9;
    }

    [data-testid="stSidebar"] {
        background: linear-gradient(180deg, #F8FAFC 0%, #FFFFFF 100%) !important;
        border-right: 1px solid var(--df-border) !important;
    }

    [data-testid="stSidebar"] * {
        color: var(--df-text);
    }

    .block-container {
        padding-top: 1.4rem;
        padding-bottom: 2.5rem;
        max-width: 1440px;
    }

    h1, h2, h3, h4, h5 {
        color: var(--df-text) !important;
        letter-spacing: -0.015em;
    }

    .section-caption {
        color: var(--df-muted);
        font-size: 0.93rem;
        margin-top: -0.25rem;
        margin-bottom: 0.85rem;
    }

    /* ---- Hero Header Banner ---- */
    .df-hero {
        position: relative;
        overflow: hidden;
        background: linear-gradient(135deg, rgba(255,255,255,0.96) 0%, rgba(239,246,255,0.82) 100%);
        backdrop-filter: blur(12px);
        -webkit-backdrop-filter: blur(12px);
        border: 1px solid var(--df-border);
        border-radius: 18px;
        padding: 1.25rem 1.5rem;
        margin-bottom: 1.15rem;
        box-shadow: 0 10px 28px -12px rgba(59, 130, 246, 0.16), 0 2px 8px rgba(15, 23, 42, 0.03);
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        justify-content: space-between;
        gap: 1rem;
        animation: cardSlideUp 0.5s cubic-bezier(0.22, 1, 0.36, 1) both;
    }

    .df-hero-badge {
        display: inline-flex;
        align-items: center;
        gap: 0.45rem;
        font-size: 0.74rem;
        font-weight: 700;
        letter-spacing: 0.08em;
        text-transform: uppercase;
        color: #0369A1;
        background: rgba(14, 165, 233, 0.10);
        border: 1px solid rgba(14, 165, 233, 0.25);
        border-radius: 999px;
        padding: 0.24rem 0.72rem;
        margin-bottom: 0.45rem;
    }

    .df-hero-title {
        margin: 0;
        font-size: 1.65rem;
        font-weight: 800;
        color: #0F172A;
        line-height: 1.2;
    }

    .df-hero-subtitle {
        margin: 0.25rem 0 0 0;
        font-size: 0.92rem;
        color: #475569;
    }

    .df-telemetry-pills {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        gap: 0.65rem;
    }

    .df-status-pill {
        display: inline-flex;
        align-items: center;
        gap: 0.55rem;
        background: rgba(255, 255, 255, 0.92);
        border: 1px solid #E2E8F0;
        border-radius: 999px;
        padding: 0.42rem 0.9rem;
        font-size: 0.82rem;
        font-weight: 600;
        color: #0F172A;
        box-shadow: 0 2px 8px rgba(15, 23, 42, 0.04);
        transition: transform 0.22s ease, border-color 0.22s ease, box-shadow 0.22s ease;
    }

    .df-status-pill:hover {
        transform: translateY(-2px);
        border-color: #93C5FD;
        box-shadow: 0 8px 18px -6px rgba(59, 130, 246, 0.22);
    }

    .df-pulse-dot {
        position: relative;
        display: inline-block;
        width: 9px;
        height: 9px;
        border-radius: 999px;
        flex-shrink: 0;
    }

    .df-pulse-dot::after {
        content: "";
        position: absolute;
        inset: 0;
        border-radius: 999px;
        animation: pulseRing 2.1s cubic-bezier(0.24, 0, 0.38, 1) infinite;
    }

    .df-pulse-dot.mint {
        background: #10B981;
    }
    .df-pulse-dot.mint::after {
        background: rgba(16, 185, 129, 0.55);
    }

    .df-pulse-dot.sky {
        background: #0EA5E9;
    }
    .df-pulse-dot.sky::after {
        background: rgba(14, 165, 233, 0.55);
    }

    .df-pulse-dot.amber {
        background: #F59E0B;
    }
    .df-pulse-dot.amber::after {
        background: rgba(245, 158, 11, 0.55);
    }

    /* ---- Elevated Frosted Cards & Chart Containers ---- */
    div[data-testid="stMetric"] {
        position: relative;
        overflow: hidden;
        background: var(--df-surface) !important;
        backdrop-filter: blur(12px);
        -webkit-backdrop-filter: blur(12px);
        border: 1px solid var(--df-border) !important;
        border-radius: 14px !important;
        padding: 0.95rem 1.1rem !important;
        box-shadow: 0 4px 14px rgba(15, 23, 42, 0.04);
        animation: cardSlideUp 0.5s cubic-bezier(0.22, 1, 0.36, 1) both;
        transition: transform 0.25s cubic-bezier(0.22, 1, 0.36, 1),
                    box-shadow 0.25s cubic-bezier(0.22, 1, 0.36, 1),
                    border-color 0.25s ease;
    }

    div[data-testid="stMetric"]:hover {
        transform: translateY(-4px);
        border-color: var(--df-border-hover) !important;
        box-shadow: 0 14px 30px -10px rgba(59, 130, 246, 0.22), 0 4px 12px rgba(15, 23, 42, 0.05);
    }

    div[data-testid="stPlotlyChart"],
    div[data-testid="stDataFrame"] {
        background: var(--df-surface);
        backdrop-filter: blur(12px);
        -webkit-backdrop-filter: blur(12px);
        border: 1px solid var(--df-border);
        border-radius: 16px;
        padding: 0.65rem 0.75rem 0.35rem 0.75rem;
        box-shadow: 0 4px 16px rgba(15, 23, 42, 0.035);
        animation: cardSlideUp 0.55s cubic-bezier(0.22, 1, 0.36, 1) both;
        transition: transform 0.28s cubic-bezier(0.22, 1, 0.36, 1),
                    box-shadow 0.28s cubic-bezier(0.22, 1, 0.36, 1),
                    border-color 0.25s ease;
    }

    div[data-testid="stPlotlyChart"]:hover,
    div[data-testid="stDataFrame"]:hover {
        transform: translateY(-4px);
        border-color: var(--df-border-hover);
        box-shadow: 0 16px 32px -12px rgba(59, 130, 246, 0.20), 0 4px 12px rgba(15, 23, 42, 0.04);
    }

    /* ---- Smooth Tab Bar & Active Slide Indicator ---- */
    div[data-baseweb="tab-list"] {
        flex-wrap: wrap !important;
        gap: 0.25rem !important;
    }

    button[data-baseweb="tab"] {
        border-radius: 10px 10px 0 0 !important;
        padding: 0.55rem 0.95rem !important;
        font-weight: 600 !important;
        font-size: 0.9rem !important;
        color: var(--df-muted) !important;
        background: transparent !important;
        transition: background-color 0.2s ease, color 0.2s ease, transform 0.15s ease !important;
    }

    button[data-baseweb="tab"]:hover {
        background: rgba(59, 130, 246, 0.08) !important;
        color: var(--df-accent) !important;
    }

    button[data-baseweb="tab"][aria-selected="true"] {
        color: var(--df-accent) !important;
        background: rgba(239, 246, 255, 0.75) !important;
    }

    div[data-baseweb="tab-highlight"] {
        background-color: var(--df-accent) !important;
        height: 3px !important;
        border-radius: 999px !important;
        transition: all 0.32s cubic-bezier(0.22, 1, 0.36, 1) !important;
    }

    div[data-baseweb="tab-border"] {
        background-color: var(--df-border) !important;
    }

    /* ---- Sidebar Controls, Export Buttons, Multiselect Pills & Buttons ---- */
    div.stDownloadButton > button,
    [data-testid="stSidebar"] div.stButton > button {
        background: #FFFFFF !important;
        color: var(--df-text) !important;
        border: 1px solid var(--df-border) !important;
        border-radius: 10px !important;
        font-weight: 600 !important;
        font-size: 0.84rem !important;
        box-shadow: 0 1px 4px rgba(15, 23, 42, 0.04);
        transition: all 0.2s cubic-bezier(0.22, 1, 0.36, 1) !important;
    }

    div.stDownloadButton > button:hover,
    [data-testid="stSidebar"] div.stButton > button:hover {
        background: #EFF6FF !important;
        border-color: var(--df-accent) !important;
        color: #1D4ED8 !important;
        transform: translateY(-1px);
        box-shadow: 0 6px 14px -6px rgba(59, 130, 246, 0.28);
    }

    div.stDownloadButton > button:active,
    [data-testid="stSidebar"] div.stButton > button:active {
        transform: scale(0.98) !important;
    }

    /* Sky-blue filter pills */
    span[data-baseweb="tag"] {
        background-color: #EFF6FF !important;
        border: 1px solid #BFDBFE !important;
        color: #1E40AF !important;
        border-radius: 999px !important;
        font-weight: 600 !important;
        transition: background-color 0.2s ease, border-color 0.2s ease, transform 0.15s ease !important;
    }

    span[data-baseweb="tag"]:hover {
        background-color: #DBEAFE !important;
        border-color: #60A5FA !important;
        transform: translateY(-1px);
    }

    span[data-baseweb="tag"] svg {
        fill: #2563EB !important;
    }

    div[data-baseweb="select"] > div,
    div[data-baseweb="input"] > div {
        background-color: #FFFFFF !important;
        border-color: var(--df-border) !important;
        border-radius: 10px !important;
        transition: border-color 0.2s ease, box-shadow 0.2s ease !important;
    }

    div[data-baseweb="select"] > div:focus-within,
    div[data-baseweb="input"] > div:focus-within {
        border-color: var(--df-accent) !important;
        box-shadow: 0 0 0 3px rgba(59, 130, 246, 0.15) !important;
    }

    /* Radio pill transitions */
    div[role="radiogroup"] label {
        background: #F8FAFC;
        border: 1px solid #E2E8F0;
        border-radius: 999px;
        padding: 0.25rem 0.85rem;
        margin-right: 0.35rem;
        transition: all 0.2s ease;
    }

    div[role="radiogroup"] label:hover {
        background: #EFF6FF;
        border-color: #93C5FD;
    }

    /* Clean light divider */
    hr {
        border-color: #E2E8F0 !important;
    }

    /* ---- Accessibility: Reduced Motion ---- */
    @media (prefers-reduced-motion: reduce) {
        *, *::before, *::after {
            animation-duration: 0.01ms !important;
            animation-iteration-count: 1 !important;
            transition-duration: 0.01ms !important;
        }
        .df-pulse-dot::after {
            animation: none !important;
            opacity: 0 !important;
        }
    }
</style>
"""


def inject_bright_motion_theme() -> None:
    """Inject the bright alabaster/sky-blue CSS and keyframe motion choreography."""
    st.markdown(MOTION_CSS, unsafe_allow_html=True)
