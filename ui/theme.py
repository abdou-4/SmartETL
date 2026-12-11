"""Interface theme: the dark-theme CSS, status chip labels/colors
and the shared status helpers. No session state, no execution logic.
"""

from __future__ import annotations

import re
from typing import Any

CHIP_LABELS = {
    "pending": "waiting",
    "running": "running",
    "success": "success",
    "failed": "failed",
    # Phase 3.7: the overall result of a multi-destination fan-out.
    "partial_failure": "partial failure",
}

STATUS_COLORS = {"success": "#3DD68C", "failed": "#FF6B6B",
                 "running": "#5C9DFF", "partial_failure": "#D9B45C"}

# Text status labels - no glyphs, no emojis.
STATUS_WORDS = {"success": "OK", "failed": "FAILED", "running": "RUNNING",
                "partial_failure": "PARTIAL FAILURE"}

VALID_STATUSES = frozenset({"pending", "running", "success", "failed",
                            "partial_failure"})

def _status_class(status: Any) -> str:
    """Return a whitelisted CSS status class for untrusted status values."""
    value = str(status or "pending")
    return value if value in VALID_STATUSES else "pending"

# Regex matching actual emojis (pictographic symbols). Deliberately does NOT
# match typographic characters such as the arrow U+2192 used in flow diagrams.
EMOJI_PATTERN = re.compile(
    "[\\U0001F000-\\U0001FAFF\\u2600-\\u27BF\\u2B00-\\u2BFF\\uFE0F\\u20E3]"
)

def contains_emoji(text: Any) -> bool:
    """True when the text contains an emoji (used by tests and reviews)."""
    return bool(EMOJI_PATTERN.search(str(text)))

CSS = """
<style>
    /* ---- Design tokens (kept in tune with .streamlit/config.toml) -------- */
    :root {
        --etl-bg: #0E1117;
        --etl-surface: #131822;
        --etl-border: #222A3A;
        --etl-border-strong: #303A50;
        --etl-text: #E8EDF4;
        --etl-muted: #8B97AB;
        --etl-faint: #5B6678;
        --etl-accent: #5C9DFF;
        --etl-ok: #3DD68C;
        --etl-err: #FF6B6B;
        --etl-warn: #D9B45C;
        --etl-radius: 14px;
    }

    /* ---- Page frame ------------------------------------------------------ */
    .block-container { padding-top: 2.2rem; padding-bottom: 3rem; max-width: 1140px; }
    [data-testid="stHeader"] { background: transparent; }
    footer, #MainMenu { visibility: hidden; }
    hr { border-color: var(--etl-border) !important; }
    [data-testid="stCaptionContainer"] { color: var(--etl-muted); }

    /* ---- Page header ----------------------------------------------------- */
    .etl-header { display: flex; align-items: flex-end; justify-content: space-between;
                  gap: 16px; flex-wrap: wrap; margin: 0 0 1.4rem 0; }
    .etl-title { font-size: 1.9rem; font-weight: 700; letter-spacing: -0.02em;
                 line-height: 1.15; color: var(--etl-text); }
    .etl-sub { font-size: 0.95rem; color: var(--etl-muted); margin-top: 6px;
               max-width: 720px; line-height: 1.45; }
    .etl-sub code, .etl-kv code, .etl-step code { font-size: 0.85em; }
    .etl-header-right { display: flex; gap: 8px; align-items: center; }

    /* ---- Sidebar --------------------------------------------------------- */
    [data-testid="stSidebar"] { border-right: 1px solid var(--etl-border); }
    [data-testid="stSidebarNav"]::before {
        content: "SmartETL"; display: block; font-size: 1.1rem; font-weight: 700;
        letter-spacing: -0.01em; color: var(--etl-text);
        padding: 1.1rem 1.1rem 0.7rem 1.1rem;
    }
    [data-testid="stSidebarNav"] a { border-radius: 8px; margin: 1px 8px; }

    /* ---- Section labels -------------------------------------------------- */
    .etl-section { font-size: 11.5px; font-weight: 700; letter-spacing: 1.4px;
                   color: var(--etl-muted); margin: 18px 0 8px 0;
                   text-transform: uppercase; }

    /* ---- Cards (st.container(border=True)) ------------------------------- */
    [data-testid="stVerticalBlockBorderWrapper"]:has(> div > [data-testid="stVerticalBlock"]) {
        border-radius: var(--etl-radius);
    }
    div[data-testid="stVerticalBlockBorderWrapper"] { border-color: var(--etl-border); }

    /* ---- KPI row --------------------------------------------------------- */
    [data-testid="stMetric"] { background: var(--etl-surface);
        border: 1px solid var(--etl-border); border-radius: var(--etl-radius);
        padding: 14px 18px; min-height: 96px; }
    [data-testid="stMetricLabel"] p { font-size: 12px; font-weight: 600;
        color: var(--etl-muted); letter-spacing: 0.3px; }
    [data-testid="stMetricValue"] { font-size: 1.45rem; font-weight: 650;
        letter-spacing: -0.01em; }
    [data-testid="stMetricValue"], [data-testid="stMetricValue"] * {
        white-space: normal !important; overflow: visible !important;
        text-overflow: clip !important; overflow-wrap: anywhere; }
    [data-testid="stMetricValue"] > div { font-size: 1.2rem; line-height: 1.3; }

    /* ---- Visual data flow ------------------------------------------------ */
    .etl-flow { display: flex; align-items: center; gap: 0; overflow-x: auto;
                padding: 18px 20px; margin: 8px 0 6px 0;
                background: var(--etl-surface); border: 1px solid var(--etl-border);
                border-radius: var(--etl-radius); }
    .etl-stack { display: flex; flex-direction: column; gap: 8px;
                 flex: 0 0 112px; }
    .etl-node { position: relative; flex: 1 1 auto; min-width: min-content;
                border: 1px solid var(--etl-border); border-radius: 10px;
                background: var(--etl-bg); padding: 8px 8px 7px 20px;
                transition: border-color .2s ease, background .2s ease; }
    .etl-node::before { content: ""; position: absolute; left: 8px; top: 14px;
                        width: 7px; height: 7px; border-radius: 50%;
                        background: var(--etl-faint); }
    .etl-node .etl-t { font-size: 11px; font-weight: 650; letter-spacing: 0.2px;
                       color: #B8C2D0; overflow-wrap: normal; }
    .etl-node .etl-c { font-size: 10.5px; color: var(--etl-faint); margin-top: 2px; }
    .etl-node.running { border-color: var(--etl-accent); background: rgba(92,157,255,.07); }
    .etl-node.running::before { background: var(--etl-accent);
                                animation: etl-pulse 1.2s ease-in-out infinite; }
    .etl-node.running .etl-t { color: var(--etl-accent); }
    .etl-node.success { border-color: #2E7D5B; background: rgba(61,214,140,.06); }
    .etl-node.success::before { background: var(--etl-ok); }
    .etl-node.success .etl-t, .etl-node.success .etl-c { color: var(--etl-ok); }
    .etl-node.failed { border-color: #B3565A; background: rgba(255,107,107,.07); }
    .etl-node.failed::before { background: var(--etl-err); }
    .etl-node.failed .etl-t, .etl-node.failed .etl-c { color: var(--etl-err); }
    .etl-node.partial_failure { border-color: #8A7434; background: rgba(217,180,92,.07); }
    .etl-node.partial_failure::before { background: var(--etl-warn); }
    .etl-node.partial_failure .etl-t, .etl-node.partial_failure .etl-c { color: var(--etl-warn); }
    .etl-arrow { flex: 0 0 12px; height: 1px; background: var(--etl-border-strong); }
    @keyframes etl-pulse { 0%, 100% { opacity: 1; } 50% { opacity: .3; } }

    /* ---- Chips and tags -------------------------------------------------- */
    .etl-chip { display: inline-block; font-size: 11px; font-weight: 600;
                padding: 2px 10px; border-radius: 999px;
                border: 1px solid var(--etl-border); color: var(--etl-faint); }
    .etl-chip.running { border-color: var(--etl-accent); color: var(--etl-accent);
                        background: rgba(92,157,255,.10); }
    .etl-chip.success { border-color: #2E7D5B; color: var(--etl-ok);
                        background: rgba(61,214,140,.10); }
    .etl-chip.failed { border-color: #B3565A; color: var(--etl-err);
                       background: rgba(255,107,107,.10); }
    .etl-chip.partial_failure { border-color: #8A7434; color: var(--etl-warn);
                                background: rgba(217,180,92,.10); }
    .etl-tag { display: inline-block; font-size: 10px; font-weight: 650;
               letter-spacing: 0.8px; padding: 1px 8px; border-radius: 6px;
               border: 1px solid var(--etl-border); color: var(--etl-muted);
               text-transform: uppercase; vertical-align: middle; }
    .etl-tag.source { border-color: #2B4C77; color: var(--etl-accent);
                      background: rgba(92,157,255,.08); }
    .etl-tag.output { border-color: #2E7D5B; color: var(--etl-ok);
                      background: rgba(61,214,140,.08); }
    .etl-tag.process { border-color: #5A4C2B; color: var(--etl-warn);
                       background: rgba(217,180,92,.08); }

    /* ---- Card title and key/value grid ----------------------------------- */
    .etl-card-title { display: flex; align-items: center; gap: 10px;
                      font-size: 1.02rem; font-weight: 650; color: var(--etl-text);
                      margin-bottom: 2px; }
    .etl-card-sub { font-size: 0.85rem; color: var(--etl-muted); margin-bottom: 10px; }
    .etl-kv { display: grid; grid-template-columns: max-content 1fr;
              gap: 6px 18px; font-size: 0.88rem; margin: 6px 0 10px 0; }
    .etl-kv .k { color: var(--etl-muted); }
    .etl-kv .v { color: var(--etl-text); word-break: break-word; }

    /* ---- Transformation steps (vertical timeline) ------------------------ */
    .etl-steps { position: relative; margin: 4px 0; }
    .etl-step { display: flex; gap: 16px; padding-bottom: 18px; position: relative; }
    .etl-step:last-child { padding-bottom: 0; }
    .etl-step::before { content: ""; position: absolute; left: 13px; top: 28px;
                        bottom: 0; width: 1px; background: var(--etl-border); }
    .etl-step:last-child::before { display: none; }
    .etl-step-n { flex: 0 0 27px; height: 27px; border-radius: 50%;
                  border: 1px solid var(--etl-border-strong); background: var(--etl-bg);
                  color: var(--etl-muted); font-size: 12px; font-weight: 650;
                  display: flex; align-items: center; justify-content: center; }
    .etl-step.success .etl-step-n { border-color: #2E7D5B; color: var(--etl-ok); }
    .etl-step.failed .etl-step-n { border-color: #B3565A; color: var(--etl-err); }
    .etl-step.running .etl-step-n { border-color: var(--etl-accent);
                                    color: var(--etl-accent); }
    .etl-step-body { flex: 1; min-width: 0; }
    .etl-step-head { display: flex; justify-content: space-between; gap: 12px;
                     align-items: center; }
    .etl-step-title { font-weight: 650; font-size: 0.95rem; color: var(--etl-text); }
    .etl-step-desc { font-size: 0.88rem; color: var(--etl-muted); margin-top: 2px; }
    .etl-step-meta { font-size: 0.8rem; color: var(--etl-faint); margin-top: 3px; }

    /* ---- Widgets --------------------------------------------------------- */
    .stButton > button, .stDownloadButton > button { border-radius: 10px;
        font-weight: 600; padding: 0.55rem 1.1rem; }
    .stButton > button[kind="primary"] {
        box-shadow: 0 4px 14px rgba(92,157,255,.22); }
    [data-testid="stExpander"] details { border: 1px solid var(--etl-border);
        border-radius: var(--etl-radius); }
    [data-testid="stAlert"] { border-radius: 12px; }
    [data-testid="stDataFrame"] { border: 1px solid var(--etl-border);
        border-radius: 12px; overflow: hidden; }
    [data-baseweb="tab-list"] { gap: 8px; border-bottom: 1px solid var(--etl-border); }
    [data-baseweb="tab"] { font-weight: 600; padding-left: 4px; padding-right: 4px; }
    div[data-testid="stForm"] { border: 1px solid var(--etl-border);
        border-radius: var(--etl-radius); }
    .etl-footer { color: var(--etl-faint); font-size: 12px; margin-top: 2.5rem;
                  padding-top: 14px; border-top: 1px solid var(--etl-border); }

    /* ---- Phase 5: readability, responsive layout, and interaction polish -- */
    .block-container { max-width: 1320px; padding-left: clamp(1rem, 3vw, 2.4rem);
                       padding-right: clamp(1rem, 3vw, 2.4rem); }
    .etl-header { padding-bottom: 1rem; border-bottom: 1px solid var(--etl-border);
                  margin-bottom: 1.6rem; }
    .etl-title { font-size: clamp(1.7rem, 2.4vw, 2.15rem); }
    .etl-section { display: flex; align-items: center; gap: 10px;
                    margin-top: 24px; margin-bottom: 11px; letter-spacing: 1.1px; }
    .etl-section::after { content: ""; height: 1px; flex: 1;
                          background: linear-gradient(90deg, var(--etl-border-strong), transparent); }
    div[data-testid="stVerticalBlockBorderWrapper"] {
        background: linear-gradient(145deg, rgba(24,31,44,.76), rgba(16,21,30,.62));
        box-shadow: 0 8px 24px rgba(0,0,0,.10);
        transition: border-color .16s ease, box-shadow .16s ease;
    }
    div[data-testid="stVerticalBlockBorderWrapper"]:hover {
        border-color: var(--etl-border-strong);
        box-shadow: 0 10px 28px rgba(0,0,0,.16);
    }
    [data-testid="stMetric"] { min-width: 0; padding: 16px 18px;
        background: linear-gradient(145deg, #171F2C, #131822); }
    [data-testid="stMetricLabel"] p { text-transform: uppercase;
        letter-spacing: .65px; font-size: 10.5px; }
    .etl-flow { scrollbar-width: thin; scrollbar-color: var(--etl-border-strong) transparent;
                scroll-snap-type: x proximity; }
    .etl-node { min-width: 112px; scroll-snap-align: start; }
    .etl-node .etl-t { overflow-wrap: anywhere; line-height: 1.3; }
    .etl-node .etl-c { line-height: 1.35; overflow-wrap: anywhere; }
    .etl-chip { white-space: nowrap; line-height: 1.55; }
    .etl-card-title { flex-wrap: wrap; row-gap: 7px; }
    .etl-card-sub { line-height: 1.5; }
    .etl-kv { grid-template-columns: minmax(110px, max-content) minmax(0, 1fr);
              line-height: 1.5; }
    .etl-issue-row { display: flex; align-items: baseline; flex-wrap: wrap;
                     gap: 6px; line-height: 1.55; margin: 5px 0; }
    .stButton > button, .stDownloadButton > button {
        min-height: 40px; transition: transform .12s ease, border-color .12s ease,
        box-shadow .12s ease; }
    .stButton > button:hover:not(:disabled),
    .stDownloadButton > button:hover:not(:disabled) {
        border-color: var(--etl-accent); box-shadow: 0 4px 14px rgba(0,0,0,.16); }
    .stButton > button:focus-visible, .stDownloadButton > button:focus-visible,
    input:focus-visible, textarea:focus-visible {
        outline: 2px solid var(--etl-accent); outline-offset: 2px; }
    [data-baseweb="input"] > div, [data-baseweb="textarea"] > div,
    [data-baseweb="select"] > div { border-radius: 9px; }
    [data-testid="stProgress"] > div > div { border-radius: 999px; }
    [data-testid="stProgress"] > div > div > div { border-radius: 999px; }
    [data-baseweb="tab"] { border-radius: 8px 8px 0 0; }
    [data-baseweb="tab"][aria-selected="true"] {
        background: rgba(92,157,255,.08); }
    [data-testid="stSidebarNav"] a[aria-current="page"] {
        background: rgba(92,157,255,.12); color: var(--etl-text);
        border-left: 2px solid var(--etl-accent); }
    @media (max-width: 900px) {
        .block-container { padding-top: 1.3rem; }
        .etl-flow { padding: 14px 12px; }
        .etl-stack { flex-basis: 120px; }
        .etl-kv { grid-template-columns: minmax(88px, max-content) minmax(0, 1fr);
                  gap: 6px 10px; }
    }
    @media (max-width: 600px) {
        .etl-header { align-items: flex-start; }
        .etl-title { font-size: 1.65rem; }
        .etl-sub { font-size: .88rem; }
        .etl-flow { margin-left: -4px; margin-right: -4px; }
        .etl-kv { grid-template-columns: 1fr; gap: 2px; }
        .etl-kv .v { margin-bottom: 7px; }
        .etl-step-head { align-items: flex-start; flex-wrap: wrap; }
    }
    @media (prefers-reduced-motion: reduce) {
        *, *::before, *::after { scroll-behavior: auto !important;
            animation-duration: .01ms !important; animation-iteration-count: 1 !important;
            transition-duration: .01ms !important; }
    }
</style>
"""
