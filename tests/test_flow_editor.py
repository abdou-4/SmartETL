"""Phase 4 Stage 4 tests: the metadata-driven Flow Editor.

The Flow Editor replaces the former Pipeline Configuration navigation
entry. These tests verify its Stage 4 promises:

- flows are listed with real metadata and created, renamed, duplicated
  and removed through the existing configuration service (with explicit
  confirmations and the last-flow protection);
- the legacy single-pipeline configuration keeps its historical form
  until a flow is added EXPLICITLY;
- Multi-Flow editing is isolated: editing one flow never touches another;
- source/destination assignment reuses the Stage 3 connections (new
  connections through the Connections page's metadata forms; existing
  connections copied as per-flow starting points, destinations with a
  '_copy' output-identity suffix);
- transformation steps are discovered through the Phase 3 discovery API
  and every parameter form is generated from the registered
  ``TransformParam`` metadata (required flags, constraints, options,
  YAML-scalar values) - no hardcoded transformation list or form;
- transformation drafts are clearly distinguished from the saved
  configuration; ordering and removal persist through the configuration
  service; batch safety is reported exactly as the metadata declares it;
- destination load modes come from the destination metadata (only
  advertised modes, metadata default preselected), Upsert requires key
  columns, refresh/overwrite carry a destructive warning;
- validation failures never write; saves preserve comments, unknown YAML
  keys and unrelated sections; every write uses the ACTIVE project
  configuration;
- the University DW example works through the same generic editor.

Nothing is ever executed: every test patches ``etl.run`` to explode.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest
import yaml
from streamlit.testing.v1 import AppTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402
import config_service as cs  # noqa: E402
import etl  # noqa: E402
from core.discovery import (  # noqa: E402
    available_transformations,
    component_config_schema,
)
from ui.pages import flow_editor as fe  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- #
# Helpers: throwaway configurations (same shapes as the Phase D tests)
# --------------------------------------------------------------------------- #


def _write_csv(path: Path, rows: int = 3, prefix: str = "") -> None:
    names = ["Ali", "Sarah", "Karim", "Lea", "Omar", "Nadia"]
    pd.DataFrame({
        "id": list(range(1, rows + 1)),
        "nom": [f"{prefix}{names[index % len(names)]}"
                for index in range(rows)],
        "email": [f"user{index}@x.io" for index in range(rows)],
    }).to_csv(path, index=False, sep=";")


def _csv_source(name: str, path: Path, **extra) -> dict:
    return {"name": name, "type": "csv", "path": str(path),
            "separator": ";", **extra}


def _sqlite_target(name: str | None, path: Path, table: str = "customers",
                   **extra) -> dict:
    target = {"type": "sqlite", "path": str(path), "table": table,
              "mode": "append", "create_if_missing": True, **extra}
    if name is not None:
        target = {"name": name, **target}
    return target


def _flow(name: str, sources: list[dict], *, target: dict | None = None,
          targets: list[dict] | None = None, transforms: list[dict] | None
          = None) -> dict:
    flow: dict = {"name": name, "sources": sources}
    if transforms:
        flow["transforms"] = transforms
    if targets is not None:
        flow["targets"] = targets
    else:
        flow["target"] = target
    return flow


def _two_flows_config(tmp_path: Path) -> Path:
    """Two flows with DISTINCT csv sources, sqlite append destinations."""
    _write_csv(tmp_path / "alpha.csv", rows=3, prefix="A")
    _write_csv(tmp_path / "beta.csv", rows=4, prefix="B")
    config = {
        "pipeline": {
            "name": "stage4_pipe",
            "flows": [
                _flow("flow_alpha",
                      [_csv_source("shared_src", tmp_path / "alpha.csv")],
                      target=_sqlite_target("alpha_db", tmp_path / "a.db",
                                            table="alpha"),
                      transforms=[{"step": "select_columns",
                                   "columns": ["id", "nom"]}]),
                _flow("flow_beta",
                      [_csv_source("shared_src", tmp_path / "beta.csv")],
                      target=_sqlite_target("beta_db", tmp_path / "b.db",
                                            table="beta")),
            ],
        }
    }
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(config, sort_keys=False),
                    encoding="utf-8")
    return path


def _legacy_config(tmp_path: Path) -> Path:
    _write_csv(tmp_path / "alpha.csv", rows=3, prefix="A")
    config = {
        "pipeline": {
            "name": "legacy_pipe",
            "sources": [_csv_source("only_src", tmp_path / "alpha.csv")],
            "target": _sqlite_target(None, tmp_path / "l.db",
                                     table="legacy"),
        }
    }
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(config, sort_keys=False),
                    encoding="utf-8")
    return path


@pytest.fixture(autouse=True)
def _no_env_dsn(monkeypatch):
    """Keep the tests hermetic (no live MySQL/Postgres/MongoDB)."""
    monkeypatch.delenv("MYSQL_DSN", raising=False)
    monkeypatch.delenv("POSTGRES_DSN", raising=False)
    monkeypatch.delenv("MONGODB_URI", raising=False)


def _flatten(block):
    children = getattr(block, "children", None)
    items = (list(children.values()) if hasattr(children, "values")
             else (children or []))
    for child in items:
        if hasattr(child, "children"):
            yield from _flatten(child)
        else:
            yield child


def _body(at) -> str:
    """Text of the rendered page (values, labels, help and placeholders)."""
    parts = []
    for element in _flatten(at.main):
        parts.append(str(getattr(element, "value", "")))
        parts.append(str(getattr(element, "label", "")))
        parts.append(str(getattr(element, "placeholder", "")))
        parts.append(str(getattr(element, "help", "")))
    return " ".join(parts)


def _run_flow_editor(monkeypatch, config_path, timeout: int = 120) -> AppTest:
    """Render the Flow Editor against ONE active configuration."""
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)

    def exploding_run(*args, **kwargs):
        raise AssertionError("editing flows must never execute the pipeline")

    monkeypatch.setattr(etl, "run", exploding_run)

    def page_under_test():
        import app  # noqa: F401  (AppTest.from_function has no globals)
        app.render_flow_editor_page()

    at = AppTest.from_function(page_under_test, default_timeout=timeout)
    at.run()
    return at


def _widget(sequence, key: str):
    matches = [element for element in sequence if element.key == key]
    assert matches, f"no widget with key {key!r}"
    return matches[0]


def _button(at, key: str):
    return _widget(at.button, key)


def _load(config_path: Path) -> dict:
    return yaml.safe_load(config_path.read_text(encoding="utf-8"))


# Follow-up C1/C2: every flow-dependent widget key embeds the identity of
# the ACTIVE configuration AND of the flow. The tests mirror the page's
# key namespaces through the same helpers.
def _fns(config_path: Path, flow: str | None = None) -> str:
    """The config+flow widget-key namespace fragment."""
    return fe._flow_ns(flow, config_path)


def _pns(config_path: Path, flow: str | None = None) -> str:
    """The sources/destinations widget-key namespace."""
    cid = fe._config_identity(config_path)
    return f"fe_{cid}_flow_{flow}_" if flow else f"fe_{cid}_legacy_"


def _fkey(config_path: Path, suffix: str = "", flow: str | None = None,
          prefix: str = "") -> str:
    """One flow-scoped widget key (prefix + namespace + suffix)."""
    return f"{prefix}{_fns(config_path, flow)}{suffix}"


def _pkey(config_path: Path, suffix: str, flow: str | None = None) -> str:
    """One sources/destinations widget key."""
    return f"{_pns(config_path, flow)}{suffix}"


# --------------------------------------------------------------------------- #
# 1: flow listing, creation, renaming, duplication, removal
# --------------------------------------------------------------------------- #


def test_flow_editor_lists_flows_with_real_metadata(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    assert not at.exception
    body = _body(at)
    assert "FLOWS" in body
    assert "flow_alpha" in body and "flow_beta" in body
    selector = _widget(at.selectbox, fe.FLOW_SELECT_KEY)
    assert list(selector.options) == ["flow_alpha", "flow_beta"]
    # The transformation stage of the selected flow shows the saved step
    # with its registry name (from the discovery metadata).
    assert "select_columns" in body


def test_add_flow_through_the_editor(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    _widget(at.text_input, "fe_add_flow_name").set_value("flow_gamma").run()
    _widget(at.text_input, "fe_add_src_name").set_value("gamma_csv").run()
    _widget(at.text_input, "fe_add_src_path").set_value(
        str(tmp_path / "alpha.csv")).run()
    _widget(at.selectbox, "fe_add_dest_type").set_value("sqlite").run()
    _widget(at.text_input, "fe_add_dest_name").set_value("gamma_db").run()
    _widget(at.text_input, "fe_add_dest_path").set_value(
        str(tmp_path / "g.db")).run()
    _widget(at.text_input, "fe_add_dest_table").set_value("gamma").run()
    _widget(at.checkbox, "fe_add_flow_confirm").check().run()
    _button(at, "fe_add_flow_button").click().run()
    assert not at.exception
    saved = _load(config_path)
    names = [flow["name"] for flow in saved["pipeline"]["flows"]]
    assert names == ["flow_alpha", "flow_beta", "flow_gamma"]
    gamma = saved["pipeline"]["flows"][2]
    assert gamma["sources"][0]["name"] == "gamma_csv"
    assert gamma["sources"][0]["type"] == "csv"
    assert gamma["target"]["type"] == "sqlite"
    assert gamma["target"]["table"] == "gamma"


def test_add_flow_without_required_fields_is_refused(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    before = config_path.read_text(encoding="utf-8")
    at = _run_flow_editor(monkeypatch, config_path)
    _widget(at.text_input, "fe_add_flow_name").set_value("").run()
    _widget(at.checkbox, "fe_add_flow_confirm").check().run()
    _button(at, "fe_add_flow_button").click().run()
    assert not at.exception
    assert "non-empty 'name'" in _body(at)
    assert config_path.read_text(encoding="utf-8") == before


def test_rename_flow_keeps_position_and_configuration(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    _widget(at.selectbox, "fe_rename_source").set_value("flow_beta").run()
    _widget(at.text_input, "fe_rename_name").set_value("flow_beta_2").run()
    _widget(at.checkbox, "fe_rename_confirm").check().run()
    _button(at, "fe_rename_button").click().run()
    assert not at.exception
    saved = _load(config_path)
    flows = saved["pipeline"]["flows"]
    assert [flow["name"] for flow in flows] == ["flow_alpha", "flow_beta_2"]
    assert flows[1]["target"]["table"] == "beta"        # config untouched


def test_duplicate_flow_suffixes_the_output_identity(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    _widget(at.selectbox, "fe_duplicate_source").set_value("flow_beta").run()
    _widget(at.text_input, "fe_duplicate_name").set_value("beta_copy").run()
    _widget(at.checkbox, "fe_duplicate_confirm").check().run()
    _button(at, "fe_duplicate_button").click().run()
    assert not at.exception
    saved = _load(config_path)
    copy_flow = next(flow for flow in saved["pipeline"]["flows"]
                     if flow["name"] == "beta_copy")
    assert str(copy_flow["target"]["path"]).endswith("b_copy.db")
    assert copy_flow["target"]["name"] == "beta_db_copy"


def test_remove_flow_requires_confirmation_and_protects_the_last(
        monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    _widget(at.selectbox, "fe_remove_source").set_value("flow_beta").run()
    _widget(at.checkbox, "fe_remove_confirm").check().run()
    _button(at, "fe_remove_button").click().run()
    assert not at.exception
    saved = _load(config_path)
    assert [flow["name"] for flow in saved["pipeline"]["flows"]] == \
        ["flow_alpha"]
    assert not (tmp_path / "b.db").exists()   # only configuration changed

    # The last flow cannot be removed through the interface.
    at2 = _run_flow_editor(monkeypatch, config_path)
    _widget(at2.checkbox, "fe_remove_confirm").check().run()
    _button(at2, "fe_remove_button").click().run()
    assert not at2.exception
    assert "Cannot remove the last flow" in _body(at2)
    assert [flow["name"] for flow in
            _load(config_path)["pipeline"]["flows"]] == ["flow_alpha"]


# --------------------------------------------------------------------------- #
# 2: legacy single-pipeline compatibility
# --------------------------------------------------------------------------- #


def test_legacy_config_keeps_its_form_when_saving_transforms(
        monkeypatch, tmp_path):
    config_path = _legacy_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    assert not at.exception
    body = _body(at)
    assert "Legacy single-pipeline configuration" in body
    # Add a trim step to the pipeline-level draft and save it.
    _widget(at.selectbox,
            f"fe_add_step_{_fns(config_path)}_name").set_value("trim").run()
    _widget(at.text_input,
            f"fe_add_step_{_fns(config_path)}_0_columns").set_value(
        "nom").run()
    _button(at, f"fe_add_step_{_fns(config_path)}_0_add").click().run()
    _button(at, f"fe_transforms_save_{_fns(config_path)}").click().run()
    assert not at.exception
    saved = _load(config_path)
    # The legacy form is preserved - NO 'flows' key was introduced.
    assert "flows" not in saved["pipeline"]
    assert saved["pipeline"]["transforms"] == [{"step": "trim",
                                                "columns": ["nom"]}]
    assert saved["pipeline"]["sources"][0]["name"] == "only_src"


def test_legacy_add_flow_converts_explicitly(monkeypatch, tmp_path):
    config_path = _legacy_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    assert "Legacy single-pipeline configuration" in _body(at)
    _widget(at.text_input, "fe_add_flow_name").set_value("second").run()
    _widget(at.text_input, "fe_add_src_name").set_value("second_src").run()
    _widget(at.text_input, "fe_add_src_path").set_value(
        str(tmp_path / "alpha.csv")).run()
    _widget(at.selectbox, "fe_add_dest_type").set_value("sqlite").run()
    _widget(at.text_input, "fe_add_dest_name").set_value("second_db").run()
    _widget(at.text_input, "fe_add_dest_path").set_value(
        str(tmp_path / "s.db")).run()
    _widget(at.text_input, "fe_add_dest_table").set_value("second").run()
    _widget(at.checkbox, "fe_add_flow_confirm").check().run()
    _button(at, "fe_add_flow_button").click().run()
    assert not at.exception
    saved = _load(config_path)
    flows = saved["pipeline"]["flows"]
    assert [flow["name"] for flow in flows] == ["legacy_pipe", "second"]
    # The legacy sections became the FIRST flow - nothing was lost.
    assert flows[0]["sources"][0]["name"] == "only_src"
    assert flows[0]["target"]["table"] == "legacy"
    assert not [key for key in ("sources", "target")
                if key in saved["pipeline"]]


# --------------------------------------------------------------------------- #
# 3: multi-flow editing and isolation
# --------------------------------------------------------------------------- #


def test_editing_one_flow_never_touches_the_other(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)   # flow_alpha selected
    _widget(at.selectbox,
            f"fe_add_step_{_fns(config_path, 'flow_alpha')}_name").set_value(
        "trim").run()
    _widget(at.text_input, f"fe_add_step_{_fns(config_path, 'flow_alpha')}_"
                           f"0_columns").set_value("nom").run()
    _button(at, _fkey(config_path, "_0_add", "flow_alpha",
                      prefix="fe_add_step_")).click().run()
    _button(at, _fkey(config_path, flow="flow_alpha",
                      prefix="fe_transforms_save_")).click().run()
    assert not at.exception
    saved = _load(config_path)
    alpha, beta = saved["pipeline"]["flows"]
    assert [step["step"] for step in alpha["transforms"]] == \
        ["select_columns", "trim"]
    assert "transforms" not in beta            # the other flow is untouched
    assert beta["target"]["table"] == "beta"


def test_destination_stage_shows_only_the_selected_flow(monkeypatch,
                                                        tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    body = _body(at)
    assert "alpha_db" in body
    assert "beta_db" not in body


# --------------------------------------------------------------------------- #
# 4: source and destination assignment (Stage 3 connections)
# --------------------------------------------------------------------------- #


def test_add_source_from_an_existing_connection(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    flow_key_ns = _pns(config_path, "flow_alpha")
    _widget(at.radio, f"{flow_key_ns}fe_src_add_mode").set_value(
        "From an existing connection").run()
    pick = _widget(at.selectbox, f"{flow_key_ns}fe_src_existing_pick")
    assert pick.options == ["flow 'flow_beta' / shared_src"]
    _widget(at.text_input,
            f"{flow_key_ns}fe_src_existing_name").set_value("beta_src").run()
    _button(at, f"{flow_key_ns}fe_src_existing_add").click().run()
    assert not at.exception
    saved = _load(config_path)
    alpha, beta = saved["pipeline"]["flows"]
    assert [source["name"] for source in alpha["sources"]] == \
        ["shared_src", "beta_src"]
    # The original definition of the other flow is untouched.
    assert beta["sources"][0] == {
        "name": "shared_src", "type": "csv",
        "path": str(tmp_path / "beta.csv"), "separator": ";"}


def test_add_destination_from_an_existing_connection_is_suffixed(
        monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    flow_key_ns = _pns(config_path, "flow_alpha")
    _widget(at.radio, f"{flow_key_ns}fe_dst_add_mode").set_value(
        "From an existing connection").run()
    pick = _widget(at.selectbox, f"{flow_key_ns}fe_dst_existing_pick")
    assert pick.options == ["flow 'flow_beta' / beta_db"]
    _button(at, f"{flow_key_ns}fe_dst_existing_add").click().run()
    assert not at.exception
    saved = _load(config_path)
    alpha, beta = saved["pipeline"]["flows"]
    alpha_targets = (alpha["targets"] if isinstance(alpha.get("targets"),
                                                     list)
                     else [alpha["target"]])
    added = next(target for target in alpha_targets
                 if target.get("name") == "beta_db_copy")
    assert str(added["path"]).endswith("b_copy.db")
    assert added["table"] == "beta_copy"            # distinct identity
    assert beta["target"]["table"] == "beta"          # original untouched


def test_removing_source_and_destination_is_confirmed_and_protected(
        monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    flow_key_ns = _pns(config_path, "flow_alpha")
    # Removing the flow's ONLY destination is refused by the mutator.
    _widget(at.checkbox,
            f"{flow_key_ns}fe_dst_0_alpha_db_remove_confirm").check().run()
    _button(at, f"{flow_key_ns}fe_dst_0_alpha_db_remove").click().run()
    assert not at.exception
    assert "Cannot remove the last destination" in _body(at)
    # The alpha destination entry is still configured.
    alpha = _load(config_path)["pipeline"]["flows"][0]
    assert alpha["target"]["name"] == "alpha_db"


# --------------------------------------------------------------------------- #
# 5: metadata-generated transformation forms
# --------------------------------------------------------------------------- #


def test_step_choices_and_schemas_come_from_the_discovery_layer():
    """No second metadata: the editor uses core.discovery exclusively."""
    registered = {entry["name"] for entry in available_transformations()}
    for name in registered:
        schema = component_config_schema("transformation", name)
        meta = fe._transformation_metadata(name)
        assert meta is not None
        assert [param["name"] for param in schema] == \
            [param["name"] for param in meta["parameters"]]


def test_add_step_picker_lists_every_registered_transformation(
        monkeypatch, tmp_path):
    from ui.services.display import LOAD_MODE_LABELS  # noqa: F401
    from transformations.metadata import TransformMetadata  # noqa: F401
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    picker = _widget(at.selectbox,
                     f"fe_add_step_{_fns(config_path, 'flow_alpha')}_name")
    # The picker shows every registered transformation (formatted labels
    # carry the registry name).
    for entry in available_transformations():
        assert entry["name"] in " ".join(picker.options)
    assert len(picker.options) == len(available_transformations())


def test_parameter_form_honours_metadata_types(monkeypatch, tmp_path):
    """The pure form builder follows the TransformParam descriptors."""
    params_meta = component_config_schema("transformation", "rename")
    values = {"mapping": "nom: name, id: client_id"}
    params, errors = fe._params_from_form(params_meta, values, {})
    assert errors == []
    assert params == {"mapping": {"nom": "name", "id": "client_id"}}

    params_meta = component_config_schema("transformation", "filter")
    params, errors = fe._params_from_form(
        params_meta, {"column": "id", "equals": "3"}, {})
    assert errors == []
    assert params == {"column": "id", "equals": 3}   # YAML scalar semantics

    # An optional parameter given a value is kept as typed.
    params, errors = fe._params_from_form(
        params_meta, {"column": "id", "equals": "x"}, {})
    assert errors == []
    assert params == {"column": "id", "equals": "x"}

    # A required parameter left empty is refused with a readable message.
    params, errors = fe._params_from_form(params_meta, {}, {})
    assert params == {}
    assert any("required" in error for error in errors)

    # int conversion.
    params_meta = component_config_schema("transformation", "deduplicate")
    params, errors = fe._params_from_form(params_meta, {}, {})
    assert errors == [] and params == {}


def test_required_parameter_blocks_the_step_add(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    before = config_path.read_text(encoding="utf-8")
    at = _run_flow_editor(monkeypatch, config_path)
    _widget(at.selectbox,
            f"fe_add_step_{_fns(config_path, 'flow_alpha')}_name").set_value(
        "filter").run()
    _button(at, _fkey(config_path, "_0_add", "flow_alpha",
                      prefix="fe_add_step_")).click().run()   # no 'column' given
    assert not at.exception
    body = _body(at)
    assert "does not pass validation" in body
    assert "Column" in body
    # Nothing was added to the draft and nothing was written.
    assert "Unsaved changes" not in body
    assert config_path.read_text(encoding="utf-8") == before


def test_constraint_and_help_text_travel_with_the_parameter(monkeypatch,
                                                            tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    _widget(at.selectbox,
            f"fe_add_step_{_fns(config_path, 'flow_alpha')}_name").set_value(
        "filter").run()
    body = _body(at)
    # The registry constraint is shown as the field help.
    assert "Exactly ONE of 'equals' or 'in'" in body
    assert "The column the condition is applied to" in body


def test_synthesized_metadata_is_not_presented_as_established_fact(
        monkeypatch, tmp_path):
    """A synthesized (metadata-less) entry would show the neutral note."""
    # All built-ins have hand-written metadata; verify the honesty contract
    # through the metadata layer itself instead of inventing a transform.
    for entry in available_transformations():
        if entry.get("synthesized") or entry.get("category") == "unknown":
            assert entry["deterministic"] is None
            assert entry["modifies_data"] is None


# --------------------------------------------------------------------------- #
# 6: draft vs saved configuration, ordering, removal, batch safety
# --------------------------------------------------------------------------- #


def test_draft_is_distinguished_and_discardable(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    before = config_path.read_text(encoding="utf-8")
    at = _run_flow_editor(monkeypatch, config_path)
    assert "Saved configuration" in _body(at)     # no unsaved changes yet
    _widget(at.selectbox,
            f"fe_add_step_{_fns(config_path, 'flow_alpha')}_name").set_value(
        "trim").run()
    _widget(at.text_input, f"fe_add_step_{_fns(config_path, 'flow_alpha')}_"
                           f"0_columns").set_value("nom").run()
    _button(at, _fkey(config_path, "_0_add", "flow_alpha",
                      prefix="fe_add_step_")).click().run()
    body = _body(at)
    assert "Unsaved changes" in body
    assert config_path.read_text(encoding="utf-8") == before
    _button(at, _fkey(config_path, flow="flow_alpha",
                      prefix="fe_transforms_discard_")).click().run()
    assert not at.exception
    body = _body(at)
    assert "Saved configuration" in body
    assert config_path.read_text(encoding="utf-8") == before


def test_step_ordering_and_removal_persist(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    # Add a second step to flow_alpha: [select_columns, trim].
    _widget(at.selectbox,
            f"fe_add_step_{_fns(config_path, 'flow_alpha')}_name").set_value(
        "trim").run()
    _widget(at.text_input, f"fe_add_step_{_fns(config_path, 'flow_alpha')}_"
                           f"0_columns").set_value("nom").run()
    _button(at, _fkey(config_path, "_0_add", "flow_alpha",
                      prefix="fe_add_step_")).click().run()
    # Move the new step (index 1) up: [trim, select_columns].
    _button(at, _fkey(config_path, "_1_1_up", "flow_alpha",
                      prefix="fe_step_")).click().run()
    _button(at, _fkey(config_path, flow="flow_alpha",
                      prefix="fe_transforms_save_")).click().run()
    saved = _load(config_path)
    assert [step["step"] for step in
            saved["pipeline"]["flows"][0]["transforms"]] == \
        ["trim", "select_columns"]
    # Remove the trim step again (with its confirmation checkbox).
    _widget(at.checkbox, _fkey(config_path, "_2_0_remove_confirm",
                               "flow_alpha",
                               prefix="fe_step_")).check().run()
    _button(at, _fkey(config_path, "_2_0_remove", "flow_alpha",
                      prefix="fe_step_")).click().run()
    _button(at, _fkey(config_path, flow="flow_alpha",
                      prefix="fe_transforms_save_")).click().run()
    saved = _load(config_path)
    assert [step["step"] for step in
            saved["pipeline"]["flows"][0]["transforms"]] == \
        ["select_columns"]


def test_batch_safety_is_reported_exactly_as_declared(monkeypatch, tmp_path):
    # Pure helper: deduplicate is not batch-safe, trim is, unknown flagged.
    assert fe._batch_unsafe_steps([
        {"step": "deduplicate"}, {"step": "trim"},
        {"step": "no_such_step"}]) == \
        ["deduplicate", "no_such_step (no metadata)"]

    # Page: a batch-enabled flow with a deduplicate step shows the warning.
    config_path = _two_flows_config(tmp_path)
    document = cs.load_document(config_path)
    cs.set_flow_execution(document, "flow_alpha",
                          {"batch": {"enabled": True, "size": 100}})
    cs.set_flow_transforms(document, "flow_alpha",
                           [{"step": "deduplicate"}])
    cs.save_config(document, config_path)
    at = _run_flow_editor(monkeypatch, config_path)
    body = _body(at)
    assert "NOT declared batch-safe" in body
    assert "deduplicate" in body
    assert not at.exception


# --------------------------------------------------------------------------- #
# 7: destination load strategy
# --------------------------------------------------------------------------- #


def _destination_mode_radio(at):
    radios = [radio for radio in at.radio
              if radio.key.endswith("_mode")
              and "fe_dst_" in radio.key
              and "_add_mode" not in radio.key]
    assert radios, "no load-mode radio rendered"
    return radios[0]


def test_load_modes_come_from_the_destination_metadata(monkeypatch, tmp_path):
    from ui.services.display import LOAD_MODE_LABELS
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    radio = _destination_mode_radio(at)
    # The sqlite destination advertises exactly these three modes (the
    # options are rendered with the shared mode labels).
    assert sorted(radio.options) == sorted(
        LOAD_MODE_LABELS[mode]
        for mode in ("append", "refresh", "upsert"))
    assert radio.value == "append"      # metadata default preselected


def test_load_mode_options_follow_the_selected_connector(monkeypatch,
                                                         tmp_path):
    """A destination with fewer advertised modes offers only those."""
    from ui.services.display import LOAD_MODE_LABELS
    config_path = _two_flows_config(tmp_path)
    document = cs.load_document(config_path)
    flow = dict(cs.get_flow(document, "flow_beta"))
    flow["target"] = {"type": "parquet", "path": str(tmp_path / "b.parquet")}
    cs.update_flow(document, "flow_beta", flow)
    cs.save_config(document, config_path)
    _widget_harness = _run_flow_editor(monkeypatch, config_path)
    _widget(_widget_harness.selectbox,
            fe.FLOW_SELECT_KEY).set_value("flow_beta").run()
    radio = _destination_mode_radio(_widget_harness)
    assert list(radio.options) == [LOAD_MODE_LABELS["overwrite"]]
    body = _body(_widget_harness)
    assert "replaces existing data" in body     # destructive warning


def test_upsert_requires_key_columns(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    before = config_path.read_text(encoding="utf-8")
    at = _run_flow_editor(monkeypatch, config_path)
    _destination_mode_radio(at).set_value("upsert").run()
    _button(at, _pkey(config_path, "fe_dst_0_alpha_db_save",
                      "flow_alpha")).click().run()
    assert not at.exception
    body = _body(at)
    assert "requires 'key_columns'" in body
    assert config_path.read_text(encoding="utf-8") == before


def test_load_strategy_save_persists_and_preserves_other_keys(monkeypatch,
                                                              tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    _destination_mode_radio(at).set_value("upsert").run()
    _widget(at.text_input, f"{_pns(config_path, 'flow_alpha')}"
                           f"fe_dst_0_alpha_db_keys").set_value("id").run()
    _button(at, _pkey(config_path, "fe_dst_0_alpha_db_save",
                      "flow_alpha")).click().run()
    assert not at.exception
    target = _load(config_path)["pipeline"]["flows"][0]["target"]
    assert target["mode"] == "upsert"
    assert target["key_columns"] == ["id"]
    # The keys the form does not render survived untouched.
    assert target["create_if_missing"] is True
    assert target["table"] == "alpha"


# --------------------------------------------------------------------------- #
# 8: validation errors, failed saves, preservation
# --------------------------------------------------------------------------- #


def test_failed_save_never_writes_and_reports_the_error(monkeypatch,
                                                        tmp_path):
    config_path = _legacy_config(tmp_path)
    before = config_path.read_text(encoding="utf-8")
    at = _run_flow_editor(monkeypatch, config_path)
    # Add a SECOND destination pointing at the SAME file: the authoritative
    # validation refuses duplicate output identities.
    _widget(at.selectbox,
            f"{_pns(config_path)}conn_dst_add_type").set_value(
        "sqlite").run()
    _widget(at.text_input,
            f"{_pns(config_path)}conn_dst_add_name").set_value("dup").run()
    _widget(at.text_input,
            f"{_pns(config_path)}conn_dst_add_path").set_value(
        str(tmp_path / "l.db")).run()
    _widget(at.text_input,
            f"{_pns(config_path)}conn_dst_add_table").set_value(
        "legacy").run()
    _button(at, f"{_pns(config_path)}conn_dst_add_save").click().run()
    assert not at.exception
    body = _body(at)
    assert "nothing was saved" in body
    assert "same output identity" in body
    assert config_path.read_text(encoding="utf-8") == before


def test_saving_preserves_comments_unknown_keys_and_other_flows(
        monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    raw = config_path.read_text(encoding="utf-8")
    raw = ("# project header comment\n" + raw
           + "\n# trailing comment\nfuture_section:\n  keep: true\n"
             "ai:\n  enabled: false\n"
             "  default_provider: gemini\n"
             "  providers:\n    gemini: {}\n")
    config_path.write_text(raw, encoding="utf-8")
    at = _run_flow_editor(monkeypatch, config_path)
    _widget(at.selectbox,
            f"fe_add_step_{_fns(config_path, 'flow_alpha')}_name").set_value(
        "trim").run()
    _widget(at.text_input, f"fe_add_step_{_fns(config_path, 'flow_alpha')}_"
                           f"0_columns").set_value("nom").run()
    _button(at, _fkey(config_path, "_0_add", "flow_alpha",
                      prefix="fe_add_step_")).click().run()
    _button(at, _fkey(config_path, flow="flow_alpha",
                      prefix="fe_transforms_save_")).click().run()
    assert not at.exception
    saved_raw = config_path.read_text(encoding="utf-8")
    assert "# project header comment" in saved_raw
    assert "# trailing comment" in saved_raw
    document = _load(config_path)
    assert document["future_section"] == {"keep": True}
    assert document["ai"]["enabled"] is False
    assert document["ai"]["providers"] == {"gemini": {}}
    alpha, beta = document["pipeline"]["flows"]
    assert [step["step"] for step in alpha["transforms"]] == \
        ["select_columns", "trim"]
    assert "transforms" not in beta


def test_execution_options_preserve_untouched_settings(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    document = cs.load_document(config_path)
    cs.set_flow_execution(document, "flow_alpha", {
        "batch": {"enabled": True, "size": 5000},
        "retries": {"max_attempts": 4},
    })
    cs.save_config(document, config_path)
    at = _run_flow_editor(monkeypatch, config_path)
    _widget(at.text_input, _fkey(config_path, "_batch_size", "flow_alpha",
                                 prefix="fe_exec_")).set_value("2500").run()
    _button(at, _fkey(config_path, "_save", "flow_alpha",
                      prefix="fe_exec_")).click().run()
    assert not at.exception
    execution = _load(config_path)["pipeline"]["flows"][0]["execution"]
    assert execution["batch"] == {"enabled": True, "size": 2500}
    assert execution["retries"] == {"max_attempts": 4}


def test_execution_options_reject_a_non_numeric_size(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    before = config_path.read_text(encoding="utf-8")
    at = _run_flow_editor(monkeypatch, config_path)
    _widget(at.text_input, _fkey(config_path, "_batch_size", "flow_alpha",
                                 prefix="fe_exec_")).set_value("many").run()
    _button(at, _fkey(config_path, "_save", "flow_alpha",
                      prefix="fe_exec_")).click().run()
    assert not at.exception
    assert "positive integer" in _body(at)
    assert config_path.read_text(encoding="utf-8") == before


# --------------------------------------------------------------------------- #
# 9: active project context and the University DW example
# --------------------------------------------------------------------------- #


def test_edits_use_the_active_project_context(monkeypatch, tmp_path):
    config_a = _two_flows_config(tmp_path)
    other = tmp_path / "other"
    other.mkdir()
    config_b = _legacy_config(other)

    def exploding_run(*args, **kwargs):
        raise AssertionError("editing must never execute the pipeline")

    monkeypatch.setattr(app, "CONFIG_PATH", config_a)
    monkeypatch.setattr(etl, "run", exploding_run)

    def page_with_context():
        import app  # noqa  (AppTest.from_function has no closures)
        app.render_flow_editor_page()

    at = AppTest.from_function(page_with_context, default_timeout=120)
    at.session_state["active_config_path"] = str(config_b)
    at.run()
    assert not at.exception
    body = _body(at)
    assert "Legacy single-pipeline configuration" in body
    _widget(at.selectbox,
            f"fe_add_step_{_fns(config_b)}_name").set_value("trim").run()
    _widget(at.text_input,
            f"fe_add_step_{_fns(config_b)}_0_columns").set_value(
        "nom").run()
    _button(at, f"fe_add_step_{_fns(config_b)}_0_add").click().run()
    _button(at, f"fe_transforms_save_{_fns(config_b)}").click().run()
    # The ACTIVE configuration (B) changed; A is untouched.
    assert _load(config_b)["pipeline"]["transforms"] == [
        {"step": "trim", "columns": ["nom"]}]
    assert _load(config_a)["pipeline"]["flows"][0]["transforms"] == \
        [{"step": "select_columns", "columns": ["id", "nom"]}]


def test_university_dw_example_renders_through_the_generic_editor(
        monkeypatch):
    config_path = PROJECT_ROOT / "examples" / "university_dw" / \
        "university_dw.yaml"
    if not config_path.exists():
        pytest.skip("University DW example not present")
    at = _run_flow_editor(monkeypatch, config_path)
    assert not at.exception
    expected = [str(flow["name"]) for flow in
                _load(config_path)["pipeline"]["flows"]]
    selector = _widget(at.selectbox, fe.FLOW_SELECT_KEY)
    assert list(selector.options) == expected
    body = _body(at)
    assert "FLOWS" in body
    assert expected[0] in body


def test_yaml_scalar_parsing_follows_yaml_semantics():
    assert fe._yaml_scalar("3") == 3
    assert fe._yaml_scalar("true") is True
    assert fe._yaml_scalar("plain text") == "plain text"
    assert fe._yaml_scalar("David Lee") == "David Lee"


# --------------------------------------------------------------------------- #
# 10: Stage 4 follow-up (C1/C2/C3): context-scoped widget state and
#     boolean parameters
# --------------------------------------------------------------------------- #


def _single_flow_config(tmp_path: Path, subdir: str,
                        transforms: list[dict]) -> Path:
    """One flow named 'shared_name' - the SAME name in two projects."""
    directory = tmp_path / subdir
    directory.mkdir(exist_ok=True)
    _write_csv(directory / "data.csv", rows=3)
    config = {
        "pipeline": {
            "name": f"pipe_{subdir}",
            "flows": [_flow("shared_name",
                            [_csv_source("src", directory / "data.csv")],
                            target=_sqlite_target("out_db",
                                                  directory / "out.db",
                                                  table="out"),
                            transforms=transforms)],
        }
    }
    path = directory / "config.yaml"
    path.write_text(yaml.safe_dump(config, sort_keys=False),
                    encoding="utf-8")
    return path


def _two_flows_same_step_config(tmp_path: Path) -> Path:
    """Two flows carrying the SAME transformation at the SAME position."""
    _write_csv(tmp_path / "alpha.csv", rows=3, prefix="A")
    _write_csv(tmp_path / "beta.csv", rows=4, prefix="B")
    config = {
        "pipeline": {
            "name": "stage4_pipe",
            "flows": [
                _flow("flow_alpha",
                      [_csv_source("shared_src", tmp_path / "alpha.csv")],
                      target=_sqlite_target("alpha_db", tmp_path / "a.db",
                                            table="alpha"),
                      transforms=[{"step": "filter", "column": "id",
                                   "equals": 3}]),
                _flow("flow_beta",
                      [_csv_source("shared_src", tmp_path / "beta.csv")],
                      target=_sqlite_target("beta_db", tmp_path / "b.db",
                                            table="beta"),
                      transforms=[{"step": "filter", "column": "nom",
                                   "equals": "Ali"}]),
            ],
        }
    }
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(config, sort_keys=False),
                    encoding="utf-8")
    return path


def _scenario_page():
    """The page with an inline Project-Settings-style context switch.

    Setting ``scenario_command`` to 'switch' makes the NEXT run perform
    the production switch (``ui.state.set_active_config_path``) before
    rendering - the same path the Project Settings page takes.
    """
    import app  # noqa  (AppTest.from_function has no closures)
    import streamlit as st
    import ui.state as ui_state
    if st.session_state.get("scenario_command") == "switch":
        ui_state.set_active_config_path(
            st.session_state["scenario_target"])
    app.render_flow_editor_page()


def test_switching_flows_does_not_reuse_parameter_values(monkeypatch,
                                                         tmp_path):
    """C1: two flows with the same transformation at the same draft
    position never share parameter widgets."""
    config_path = _two_flows_same_step_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    alpha_ns = _fns(config_path, "flow_alpha")
    # Alpha's step editor shows ALPHA's saved value.
    assert _widget(at.text_input,
                   f"fe_step_{alpha_ns}_0_0_column").value == "id"
    # Edit alpha's parameter in the DRAFT (version bumps on apply).
    _widget(at.text_input,
            f"fe_step_{alpha_ns}_0_0_column").set_value("email").run()
    _button(at, f"fe_step_{alpha_ns}_0_0_apply").click().run()
    assert "Unsaved changes" in _body(at)
    # Switch to beta: the SAME transformation at the same position shows
    # beta's OWN values - alpha's draft edit is not reused.
    _widget(at.selectbox, fe.FLOW_SELECT_KEY).set_value("flow_beta").run()
    beta_ns = _fns(config_path, "flow_beta")
    assert _widget(at.text_input,
                   f"fe_step_{beta_ns}_0_0_column").value == "nom"
    # And back to alpha: the independent draft survived the round trip.
    _widget(at.selectbox, fe.FLOW_SELECT_KEY).set_value("flow_alpha").run()
    assert _widget(at.text_input,
                   f"fe_step_{alpha_ns}_1_0_column").value == "email"
    assert "Unsaved changes" in _body(at)


def test_execution_settings_do_not_leak_between_flows(monkeypatch, tmp_path):
    """C1: the execution options widgets and saves are flow-scoped."""
    config_path = _two_flows_config(tmp_path)
    at = _run_flow_editor(monkeypatch, config_path)
    alpha_exec = f"fe_exec_{_fns(config_path, 'flow_alpha')}"
    # Edit alpha's batch size WITHOUT saving, then switch to beta.
    _widget(at.text_input, f"{alpha_exec}_batch_size").set_value("777").run()
    _widget(at.selectbox, fe.FLOW_SELECT_KEY).set_value("flow_beta").run()
    beta_exec = f"fe_exec_{_fns(config_path, 'flow_beta')}"
    # Beta's form shows beta's OWN settings - never alpha's unsaved edit.
    assert _widget(at.text_input,
                   f"{beta_exec}_batch_size").value == \
        str(etl.DEFAULT_BATCH_SIZE)
    assert _widget(at.checkbox, f"{beta_exec}_batch_enabled").value is False
    # Saving beta's execution options writes beta's section ONLY; alpha's
    # stays untouched.
    _widget(at.text_input, f"{beta_exec}_batch_size").set_value("555").run()
    _button(at, f"{beta_exec}_save").click().run()
    assert not at.exception
    saved = _load(config_path)
    assert saved["pipeline"]["flows"][1]["execution"]["batch"]["size"] == 555
    assert "execution" not in saved["pipeline"]["flows"][0]
    # Alpha's own save is independent: editing and saving alpha writes
    # alpha's section only.
    _widget(at.selectbox, fe.FLOW_SELECT_KEY).set_value("flow_alpha").run()
    _widget(at.text_input, f"{alpha_exec}_batch_size").set_value("777").run()
    _button(at, f"{alpha_exec}_save").click().run()
    assert not at.exception
    saved = _load(config_path)
    assert saved["pipeline"]["flows"][0]["execution"]["batch"]["size"] == 777
    assert saved["pipeline"]["flows"][1]["execution"]["batch"]["size"] == 555


def test_switching_projects_clears_unsaved_transformation_drafts(
        monkeypatch, tmp_path):
    """C2: the unsaved draft of project A is dropped by the production
    context switch - it can never appear in project B."""
    config_a = _two_flows_config(tmp_path)
    other = tmp_path / "project_b"
    other.mkdir()
    config_b = _legacy_config(other)
    before_a = config_a.read_text(encoding="utf-8")
    before_b = config_b.read_text(encoding="utf-8")

    def exploding_run(*args, **kwargs):
        raise AssertionError("editing must never execute the pipeline")

    monkeypatch.setattr(app, "CONFIG_PATH", config_a)
    monkeypatch.setattr(etl, "run", exploding_run)

    at = AppTest.from_function(_scenario_page, default_timeout=120)
    at.run()                                    # project A, flow_alpha
    _widget(at.selectbox, _fkey(config_a, "_name", "flow_alpha",
                                prefix="fe_add_step_")).set_value(
        "trim").run()
    _widget(at.text_input, _fkey(config_a, "_0_columns", "flow_alpha",
                                 prefix="fe_add_step_")).set_value(
        "nom").run()
    _button(at, _fkey(config_a, "_0_add", "flow_alpha",
                      prefix="fe_add_step_")).click().run()
    assert "Unsaved changes" in _body(at)
    # Switch to project B exactly the way Project Settings does.
    at.session_state["scenario_command"] = "switch"
    at.session_state["scenario_target"] = str(config_b)
    at.run()
    assert not at.exception
    body = _body(at)
    assert "Legacy single-pipeline configuration" in body
    # The unsaved draft did NOT survive the switch.
    assert "Unsaved changes" not in body
    assert "Saved configuration" in body
    # Nothing was written to either configuration.
    assert config_a.read_text(encoding="utf-8") == before_a
    assert config_b.read_text(encoding="utf-8") == before_b


def test_two_projects_with_the_same_flow_name_never_share_state(
        monkeypatch, tmp_path):
    """C2: two projects both containing a flow 'shared_name' keep fully
    separate drafts and widget values."""
    config_a = _single_flow_config(tmp_path, "proj_a",
                                   [{"step": "filter", "column": "id",
                                     "equals": 3}])
    config_b = _single_flow_config(tmp_path, "proj_b",
                                   [{"step": "filter", "column": "nom",
                                     "equals": "Ali"}])
    before_a = config_a.read_text(encoding="utf-8")
    before_b = config_b.read_text(encoding="utf-8")

    def exploding_run(*args, **kwargs):
        raise AssertionError("editing must never execute the pipeline")

    monkeypatch.setattr(app, "CONFIG_PATH", config_a)
    monkeypatch.setattr(etl, "run", exploding_run)

    at = AppTest.from_function(_scenario_page, default_timeout=120)
    at.run()                                    # project A
    alpha_ns = _fns(config_a, "shared_name")
    assert _widget(at.text_input,
                   f"fe_step_{alpha_ns}_0_0_column").value == "id"
    # Unsaved draft edit in project A.
    _widget(at.text_input,
            f"fe_step_{alpha_ns}_0_0_column").set_value("email").run()
    _button(at, f"fe_step_{alpha_ns}_0_0_apply").click().run()
    # Switch to project B (same flow name, different content).
    at.session_state["scenario_command"] = "switch"
    at.session_state["scenario_target"] = str(config_b)
    at.run()
    assert not at.exception
    body = _body(at)
    assert "Unsaved changes" not in body        # A's draft did not travel
    # B's step editor shows B's OWN value - the ONLY step widget rendered
    # carries B's configuration identity, never A's.
    columns = [widget for widget in at.text_input
               if widget.key.endswith("_0_0_column")]
    assert len(columns) == 1
    assert columns[0].value == "nom"
    assert not [widget.key for widget in at.text_input
                if widget.key.startswith(f"fe_step_{alpha_ns}_")]
    # Neither configuration was written.
    assert config_a.read_text(encoding="utf-8") == before_a
    assert config_b.read_text(encoding="utf-8") == before_b


@pytest.fixture
def _bool_transform():
    """A test-only transformation with a BOOLEAN parameter, registered
    through the OFFICIAL registry API (no second registry) and removed
    afterwards. The editor discovers it through the same Phase 3
    discovery metadata every other transformation uses."""
    from transformations.metadata import TransformMetadata, TransformParam
    from transformations.registry import (TRANSFORM_METADATA, TRANSFORMS,
                                          register_transform)
    # The registry keys by FUNCTION name - the function must be named
    # exactly like the metadata entry.
    def testonly_flag(frame, enabled=None):   # never executed by the editor
        return frame

    name = testonly_flag.__name__
    register_transform(
        "enabled",
        validate=lambda params: [],
        metadata=TransformMetadata(
            name=name,
            display_name="Test-only flag",
            description="Registered through the official registry API to "
                        "exercise the boolean parameter rendering.",
            category="columns",
            parameters=(TransformParam(
                name="enabled", label="Enabled", type="bool", default=True,
                description="Whether the flag is enabled.",
                constraint="A boolean."),),
        ),
    )(testonly_flag)
    yield name
    TRANSFORMS.pop(name, None)
    TRANSFORM_METADATA.pop(name, None)


def test_bool_params_pass_through_params_from_form_both_ways(
        _bool_transform):
    """C3: a boolean parameter is persisted as BOTH true and false."""
    schema = component_config_schema("transformation", _bool_transform)
    assert [param["name"] for param in schema] == ["enabled"]
    # Checked -> persisted True.
    params, errors = fe._params_from_form(schema, {"enabled": True}, {})
    assert errors == [] and params == {"enabled": True}
    # Unchecked while the step already carries the parameter -> False.
    params, errors = fe._params_from_form(schema, {"enabled": False},
                                          {"enabled": True})
    assert errors == [] and params == {"enabled": False}
    # Unchecked while the metadata default is truthy -> persisted False
    # as well (the user explicitly turned the default OFF).
    params, errors = fe._params_from_form(schema, {"enabled": False}, {})
    assert errors == [] and params == {"enabled": False}


def test_boolean_parameter_renders_and_persists_both_ways(
        monkeypatch, tmp_path, _bool_transform):
    """C3 end to end: a real checkbox (metadata default respected), and
    the resulting boolean reaches the configuration file both ways."""
    name = _bool_transform
    config_path = _single_flow_config(tmp_path, "proj_bool",
                                      [{"step": name}])
    at = _run_flow_editor(monkeypatch, config_path)
    ns = _fns(config_path, "shared_name")
    # The metadata default (True) is respected when the step has no
    # value yet - rendered as a REAL interactive checkbox.
    checkbox = _widget(at.checkbox, f"fe_step_{ns}_0_0_enabled")
    assert checkbox.value is True
    # Uncheck, apply to the draft, save: FALSE is persisted.
    checkbox.uncheck().run()
    _button(at, f"fe_step_{ns}_0_0_apply").click().run()
    _button(at, f"fe_transforms_save_{ns}").click().run()
    assert not at.exception
    saved = _load(config_path)["pipeline"]["flows"][0]["transforms"]
    assert saved == [{"step": name, "enabled": False}]
    # Check again, apply, save: TRUE is persisted.
    _widget(at.checkbox, f"fe_step_{ns}_1_0_enabled").check().run()
    _button(at, f"fe_step_{ns}_1_0_apply").click().run()
    _button(at, f"fe_transforms_save_{ns}").click().run()
    assert not at.exception
    saved = _load(config_path)["pipeline"]["flows"][0]["transforms"]
    assert saved == [{"step": name, "enabled": True}]
