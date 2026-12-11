"""Streamlit application entry point: navigation and page wiring only.
All pages live in ``ui/pages`` and reuse the shared engine - this
module contains no ETL logic.
"""

from __future__ import annotations

import sys
from pathlib import Path

# Make etl.py (project root) importable no matter where streamlit is
# started from, BEFORE any interface module is imported.
_PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

# Runtime environment configuration: .env at the project root is created when
# missing (placeholder credentials) and loaded BEFORE the interface pages are
# imported (they import the shared engine and the connector modules, which
# read MYSQL_DSN / POSTGRES_DSN). Variables already exported in the
# environment keep precedence (override=False) and no credential value is
# ever printed or logged.
from smartetl_env import ensure_project_env, load_project_env  # noqa: E402

ensure_project_env()
load_project_env()

# Interface modules - imported only after the project environment is ready.
import streamlit as st  # noqa: E402

from ui.pages.ai_mapping import (  # noqa: E402,F401
    render_ai_schema_mapping_page,
)
from ui.pages.ai_settings import (  # noqa: E402,F401
    render_ai_settings_page,
)
from ui.pages.ai_transformation import (  # noqa: E402,F401
    render_ai_transformation_page,
)
from ui.pages.connections import (  # noqa: E402,F401
    render_connections_page,
)
from ui.pages.flow_editor import (  # noqa: E402,F401
    render_flow_editor_page,
)
from ui.pages.overview import (  # noqa: E402,F401
    render_overview_page,
)
from ui.pages.project_settings import (  # noqa: E402,F401
    render_project_settings_page,
)
from ui.pages.quality import (  # noqa: E402,F401
    render_data_quality_page,
)
from ui.pages.runs_activity import (  # noqa: E402,F401
    render_runs_activity_page,
)
from ui.state import (  # noqa: E402,F401
    PROJECT_ROOT,
    active_config_path,
)
from ui.theme import (  # noqa: E402,F401
    CSS,
)

# NOTE: the retired Pipeline Configuration page (ui/pages/pipeline_config.py)
# is intentionally NOT imported or navigable here - it stays importable only
# through the root app.py compatibility facade for the Phase D contract
# tests. There is no competing duplicate UI in the navigation.


def build_pages() -> dict:
    """The interface navigation: sections of pages (sidebar, no emoji).

    Phase 4 Stage 1 - approved information architecture. Every existing
    page keeps its function and behavior; the navigation is now GROUPED
    into sections:

    - Overview: what the active project is and how it is doing;
    - Pipelines: flow configuration (Pipelines / Flows) and Data Quality
      (quality / profiling);
    - Connections: the source/destination configuration and explorers
      (the Connections page, Stage 3 - metadata-driven, no placeholder
      pages);
    - AI: the AI system settings;
    - AI Assistance: the optional AI-assisted workflows (schema mapping,
      transformation assistant) - additive, never required for core ETL;
    - Project: the active-configuration selection (Project Settings).

    Phase 4.0 adds AI Settings: the one place to manage the AI system
    (global switch, provider cards, API keys in .env, connection tests,
    usage and the built-in structured-output test).

    Phase 4.1 adds AI Schema Mapping: the AI-assisted source column ->
    destination column mapping workflow (proposal, deterministic
    validation, approval, save through the configuration service).

    Phase 4.2 adds AI Transformation Assistant: registry-grounded
    transformation recommendations with deterministic validation, a
    dry-run preview and explicit approval before any configuration
    change.

    Phase 4 Stage 2 adds Project Settings: the explicit, safe selection
    of the ACTIVE configuration (project root and the examples/ subtree
    only, loaded and validated through the authoritative pathways before
    the project context switches). No placeholder pages are created;
    Runs/Activity stays a later stage.

    Phase 4 Stage 3 replaces the former Data Sources experience with the
    Connections page: one metadata-driven place to inspect and configure
    the registered sources and destinations of the active project (forms
    generated from the Phase 3 connector metadata via ``core/discovery``;
    capabilities shown exactly as advertised; connection testing only
    where the connector really implements it; bounded read-only source
    previews). The former read-only explorers are preserved inside the
    page as the "Explore configured sources" section.

    Phase 4 Stage 4 replaces the former Pipeline Configuration navigation
    entry with the Flow Editor: a generic, metadata-driven, structured
    editor for the flows of the active project (flow list and CRUD,
    source/destination assignment through the Connections page's metadata
    forms, transformation steps discovered and parameter-formed from the
    transformation metadata via ``core/discovery``, destination load
    modes restricted to the destination's advertised modes). The former
    Pipeline Configuration page module is intentionally retired from the
    navigation (its Phase D functions remain available for compatibility
    tests); there is no competing duplicate UI.

    Phase 4 Stage 5 adds the Runs & Activity page (Overview section): the
    dedicated place to EXECUTE the active project's pipelines and to
    watch this session's activity. It reuses the ONE existing execution
    layer (``ui.services.execution`` -> ``etl.run``) with the established
    run controls, destructive-load confirmations and event/progress
    callbacks - no second engine, no background workers, no execution
    during page rendering. The Activity section is honest about the
    repository's capabilities: SmartETL has no persistent run-history
    storage, so it shows only the runs that finished in the current
    browser session and states that clearly.

    Phase 2 refactor: the dedicated University DW dashboard page was
    removed. The University Data Warehouse stays available as a normal
    multi-flow example project (``examples/university_dw``), openable
    through the SAME generic pages via Project Settings (Stage 2).
    """
    return {
        "Overview": [
            st.Page(render_overview_page, title="Pipeline Overview",
                    icon=":material/account_tree:"),
            st.Page(render_runs_activity_page, title="Runs & Activity",
                    icon=":material/play_circle:"),
        ],
        "Pipelines": [
            st.Page(render_flow_editor_page, title="Flow Editor",
                    icon=":material/tune:"),
            st.Page(render_data_quality_page, title="Data Quality",
                    icon=":material/analytics:"),
        ],
        "Connections": [
            st.Page(render_connections_page, title="Connections",
                    icon=":material/database:"),
        ],
        "AI": [
            st.Page(render_ai_settings_page, title="AI Settings",
                    icon=":material/psychology:"),
        ],
        "AI Assistance": [
            st.Page(render_ai_schema_mapping_page, title="AI Schema Mapping",
                    icon=":material/compare_arrows:"),
            st.Page(render_ai_transformation_page,
                    title="AI Transformation Assistant",
                    icon=":material/auto_fix_high:"),
        ],
        "Project": [
            st.Page(render_project_settings_page, title="Project Settings",
                    icon=":material/folder_open:"),
        ],
    }


def active_config_label() -> str:
    """Human-readable one-line label of the ACTIVE configuration path.

    Shown in the sidebar so the user always sees which project is open.
    Paths inside the project root are shown relative (e.g.
    ``config.yaml`` or ``examples/university_dw/university_dw.yaml``);
    anything else falls back to the absolute path.
    """
    path = active_config_path()
    try:
        return path.relative_to(PROJECT_ROOT).as_posix()
    except ValueError:
        return str(path)


def main() -> None:
    st.set_page_config(page_title="SmartETL", page_icon=":material/hub:",
                       layout="wide")
    st.markdown(CSS, unsafe_allow_html=True)

    # The active project/configuration is ALWAYS visible (spec 4-A).
    st.sidebar.caption(f"Active configuration: `{active_config_label()}`")

    page = st.navigation(build_pages())
    page.run()

    st.markdown(
        '<div class="etl-footer">This interface reuses the etl.py pipeline '
        'and the profiling engine directly; it is not a second ETL engine. '
        'Full log: logs/etl.log</div>', unsafe_allow_html=True)


if __name__ == "__main__":
    main()
