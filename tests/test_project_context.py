"""Phase 4 Stage 1 tests: the ACTIVE project-configuration context.

The interface must always know WHICH configuration it works on and must
never reuse configuration-dependent UI state across configurations:

- the default active configuration is the historical root ``config.yaml``
  (existing behavior preserved);
- the established compatibility patch point (``app.CONFIG_PATH = ...``,
  forwarded by the facade to ``ui.state.CONFIG_PATH``) keeps working;
- switching the active configuration (``set_active_config_path``) drops
  EVERY configuration-dependent session state key, including the per-flow
  variants, so no run, report, proposal or decision of one project can
  leak into another;
- every service/page resolves the active path dynamically through
  ``ui.state.active_config_path()``.

Offline, bare-mode Streamlit session state: no server, no database.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402
from ui import state as ui_state  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = PROJECT_ROOT / "config.yaml"


@pytest.fixture(autouse=True)
def _clean_session():
    """Bare-mode ``st.session_state`` persists across tests in a process:
    start (and leave) every test with a clean, default session."""
    _clear_all()
    if ui_state.CONFIG_PATH != DEFAULT_CONFIG:
        ui_state.CONFIG_PATH = DEFAULT_CONFIG
    yield
    _clear_all()
    if ui_state.CONFIG_PATH != DEFAULT_CONFIG:
        ui_state.CONFIG_PATH = DEFAULT_CONFIG


def _clear_all() -> None:
    for key in list(st.session_state.keys()):
        del st.session_state[key]


def _populate_all_states() -> dict:
    """Create (and mark) every configuration-dependent state object."""
    created = {
        "pipeline": ui_state.get_state(),
        "multi_flow": ui_state.get_multi_flow_state(),
        "activity": ui_state.get_activity_state(),
        "quality": ui_state.get_quality_state(),
        "quality_flow": ui_state.get_quality_state("dim_clients"),
        "aqa": ui_state.get_quality_ai_state(),
        "mapping": ui_state.get_mapping_state(),
        "mapping_flow": ui_state.get_mapping_state("staging"),
        "ata": ui_state.get_transformation_state(),
        "ata_flow": ui_state.get_transformation_state("staging"),
    }
    for key, value in created.items():
        value["_touched"] = key
    return created


def _populate_flow_editor_state() -> dict:
    """Create one of EVERY Flow Editor state family (follow-up C2).

    The keys use the page's namespace shape (``fe_<config-identity>_<flow>``
    fragments) with a synthetic identity - the reset must drop them all:
    the unsaved transformation draft, the flow selection and the
    flow-dependent widget state.
    """
    keys = {
        "fe_transform_draft::abc123def456_flow_alpha": {
            "steps": [{"step": "trim"}], "version": 3},
        "fe_transform_draft::abc123def456_legacy": {
            "steps": [], "version": 1},
        "fe_flow_selection": "flow_alpha",
        "fe_step_abc123def456_flow_alpha_0_0_column": "id",
        "fe_add_step_abc123def456_flow_alpha_0_columns": "nom",
        "fe_exec_abc123def456_flow_alpha_batch_size": "777",
        "fe_transforms_save_abc123def456_flow_alpha": False,
    }
    for key, value in keys.items():
        st.session_state[key] = value
    return keys


def test_default_active_config_is_the_root_config_yaml():
    """Existing behavior: with no explicit selection the interface works
    on the historical root ``config.yaml``."""
    assert ui_state.active_config_path() == DEFAULT_CONFIG
    assert app.active_config_label() == "config.yaml"


def test_active_config_label_shows_relative_and_absolute_paths():
    outside = Path("/tmp/elsewhere/project.yaml")
    assert app.active_config_label() == "config.yaml"  # sanity, default
    st.session_state[ui_state.ACTIVE_CONFIG_KEY] = str(
        (PROJECT_ROOT / "examples" / "university_dw" / "university_dw.yaml")
        .resolve())
    assert app.active_config_label() == \
        "examples/university_dw/university_dw.yaml"
    st.session_state[ui_state.ACTIVE_CONFIG_KEY] = str(outside)
    assert app.active_config_label() == str(outside)


def test_app_config_path_patch_point_still_resolves():
    """The documented patch point survives: ``app.CONFIG_PATH = X`` is
    forwarded to ``ui.state.CONFIG_PATH`` and the dynamic resolver picks
    it up - all existing page/service tests keep working unchanged."""
    redirect = PROJECT_ROOT / "examples" / "university_dw" / \
        "university_dw.yaml"
    app.CONFIG_PATH = redirect           # facade forwards to ui.state
    try:
        assert ui_state.active_config_path() == redirect
    finally:
        ui_state.CONFIG_PATH = DEFAULT_CONFIG
    assert ui_state.active_config_path() == DEFAULT_CONFIG


def test_set_active_config_path_switches_and_clears_every_state():
    """Switching the project context drops ALL configuration-dependent
    state (base keys AND per-flow variants); fresh state is created on
    the next visit - never the previous project's objects."""
    created = _populate_all_states()
    flow_editor_keys = _populate_flow_editor_state()
    target = PROJECT_ROOT / "examples" / "university_dw" / "university_dw.yaml"

    ui_state.set_active_config_path(target)

    assert ui_state.active_config_path() == target.resolve()
    for base in ui_state.CONFIG_DEPENDENT_STATE_KEYS:
        for key in (base, f"{base}::flow::x"):
            assert key not in st.session_state
    # The whole Flow Editor namespace went with the switch (follow-up C2).
    for key in flow_editor_keys:
        assert key not in st.session_state
    # Lazy accessors create NEW objects, not the touched ones.
    fresh = ui_state.get_state()
    assert fresh is not created["pipeline"]
    assert fresh["run_state"] == "idle"
    assert "_touched" not in fresh
    assert ui_state.get_quality_state("dim_clients") is not \
        created["quality_flow"]


def test_set_active_config_path_accepts_strings_and_resolves_relative():
    ui_state.set_active_config_path("examples/university_dw/university_dw.yaml")
    assert ui_state.active_config_path() == \
        (PROJECT_ROOT / "examples/university_dw/university_dw.yaml").resolve()


def test_reset_project_context_clears_flow_editor_drafts():
    """Follow-up C2: the Flow Editor's unsaved drafts and widget state are
    configuration-dependent state - a project switch (reset) drops the
    per-flow transformation drafts of EVERY flow and configuration, the
    flow selection and the flow-dependent widget keys."""
    keys = _populate_flow_editor_state()

    ui_state.reset_project_context()

    for key in keys:
        assert key not in st.session_state
    # The draft key family the follow-up calls out explicitly:
    assert not [key for key in st.session_state
                if key.startswith("fe_transform_draft::")]


def test_reset_project_context_clears_state_but_keeps_selection():
    """Resetting drops the state keys but keeps the active configuration
    (the selection itself is not configuration-DEPENDENT state)."""
    target = PROJECT_ROOT / "config.yaml"
    ui_state.set_active_config_path(target)
    _populate_all_states()
    flow_editor_keys = _populate_flow_editor_state()

    ui_state.reset_project_context()

    for base in ui_state.CONFIG_DEPENDENT_STATE_KEYS:
        assert base not in st.session_state
    for key in flow_editor_keys:
        assert key not in st.session_state
    assert ui_state.active_config_path() == target.resolve()


def test_every_ui_module_resolves_the_active_path_dynamically():
    """Stage 1 wiring: no interface module reads the CONFIG_PATH attribute
    directly any more - all of them go through active_config_path(), so
    the future project selection (and the historical patch point) works
    everywhere."""
    ui_dir = PROJECT_ROOT / "ui"
    offenders = []
    for page in ui_dir.rglob("*.py"):
        text = page.read_text(encoding="utf-8")
        if "_ui_state.CONFIG_PATH" in text or "state.CONFIG_PATH." in text:
            offenders.append(str(page.relative_to(PROJECT_ROOT)))
    assert offenders == []
    # And the resolver is actually the wiring every service uses.
    for name in ("ui/services/forms.py", "ui/services/execution.py",
                 "ui/services/explorers.py", "ui/services/quality_widgets.py"):
        assert "active_config_path()" in (PROJECT_ROOT / name).read_text(
            encoding="utf-8"), name


def test_service_layer_writes_to_the_active_configuration(tmp_path):
    """Functional check: the shared configuration service operates on the
    ACTIVE configuration resolved through the new helper (not a hardcoded
    path). A throwaway config is activated via the module-attribute patch
    point and mutated the same way the pages mutate it."""
    import config_service
    import etl

    redirect = tmp_path / "active.yaml"
    redirect.write_bytes(DEFAULT_CONFIG.read_bytes())
    default_before = DEFAULT_CONFIG.read_bytes()

    ui_state.CONFIG_PATH = redirect          # compatibility patch point
    try:
        document = config_service.load_document(ui_state.active_config_path())
        document["pipeline"]["name"] = "stage1_active_target"
        config_service.save_config(document, ui_state.active_config_path())

        assert etl.load_config(redirect)["pipeline"]["name"] == \
            "stage1_active_target"
        # The default root config.yaml was NOT touched.
        assert DEFAULT_CONFIG.read_bytes() == default_before
    finally:
        ui_state.CONFIG_PATH = DEFAULT_CONFIG
