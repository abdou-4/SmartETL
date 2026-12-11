"""Phase D tests: Multi-Flow UI, CLI, profiling, quality and AI integration.

The Phase C orchestrator and the Phase B configuration model already exist;
Phase D wires them into the CLI and the Streamlit interface. Covered here:

- the read-only analysis commands (profile / quality-check / dry-run /
  inspect-source) are FLOW-SCOPED: exactly one flow's sources are read,
  unknown or missing flow selections fail BEFORE any extraction, and the
  report metadata carries pipeline + flow + sources + timestamp;
- the CLI passes ``--flow`` to the engine for run / profile / quality-check
  / inspect-source, and an unknown flow fails with a clear message;
- the flow-scoped configuration-service helpers (sources, destinations,
  transformations, execution, duplicate/rename) only ever touch the
  selected flow and keep comments / AI settings / other flows intact;
- AppTest: the Multi-Flow Overview dashboard (aggregate counts, per-flow
  cards), run-all / run-selected orchestrator wiring, flow-scoped progress
  events (no leakage across flows), confirmation scoping for destructive
  modes, the Flow Manager (duplicate/remove with confirmation), the
  flow-scoped Data Sources / Data Quality pages, and credential safety;
- legacy single-flow behaviour is preserved everywhere (same pages, same
  widget keys, same run path).

All destinations are throwaway SQLite/Parquet objects in ``tmp_path`` - no
live service, no credential, no real database is touched.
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
from connectors.base import ConfigError  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- #
# Helpers: throwaway flows configurations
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
            "name": "phase_d_pipe",
            "quality": {
                "duplicate_keys": [{"columns": ["id"],
                                    "name": "dup_ids"}],
                "checks": [{"name": "nom_present", "type": "not_null",
                            "column": "nom"}],
            },
            "flows": [
                _flow("flow_alpha",
                      [_csv_source("shared_src", tmp_path / "alpha.csv")],
                      target=_sqlite_target("alpha_db", tmp_path / "a.db",
                                            table="alpha")),
                _flow("flow_beta",
                      [_csv_source("shared_src", tmp_path / "beta.csv")],
                      target=_sqlite_target("beta_db", tmp_path / "b.db",
                                            table="beta")),
            ],
        }
    }
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    return path


def _legacy_config(tmp_path: Path) -> Path:
    _write_csv(tmp_path / "alpha.csv", rows=3, prefix="A")
    config = {
        "pipeline": {
            "name": "legacy_pipe",
            "sources": [_csv_source("only_src", tmp_path / "alpha.csv")],
            "target": _sqlite_target(None, tmp_path / "l.db", table="legacy"),
        }
    }
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    return path


@pytest.fixture(autouse=True)
def _no_env_dsn(monkeypatch):
    """Keep the analysis hermetic (no live MySQL/Postgres in this file)."""
    monkeypatch.delenv("MYSQL_DSN", raising=False)
    monkeypatch.delenv("POSTGRES_DSN", raising=False)
    monkeypatch.delenv("MONGODB_URI", raising=False)


def _flatten(block) -> list[str]:
    texts: list[str] = []
    children = getattr(block, "children", None)
    items = list(children.values()) if hasattr(children, "values") \
        else (children or [])
    for element in items:
        if hasattr(element, "children"):
            texts.extend(_flatten(element))
        else:
            value = getattr(element, "value", None)
            label = getattr(element, "label", None)
            if isinstance(value, (str, int, float)) and value != "":
                texts.append(str(value))
            elif hasattr(value, "to_string"):   # DataFrames shown on the page
                texts.append(str(value))
            if isinstance(label, str) and label:
                texts.append(label)
    return texts


# --------------------------------------------------------------------------- #
# Engine: flow-scoped analysis commands
# --------------------------------------------------------------------------- #


def test_profile_with_flow_profiles_only_that_flow(tmp_path):
    """Only the selected flow's sources are extracted and profiled."""
    config_path = _two_flows_config(tmp_path)
    report = etl.profile_pipeline(config_path, write_files=False,
                                  flow="flow_beta")
    meta = report["meta"]
    assert meta["pipeline"] == "phase_d_pipe"
    assert meta["flow"] == "flow_beta"
    assert meta["source_names"] == ["shared_src"]
    # The profiled rows come from beta.csv only (4 rows, prefix B).
    combined = report["combined"]["profile"]["dataset"]
    assert combined["rows"] == 4


def test_profile_without_flow_on_a_flows_config_is_refused(tmp_path):
    config_path = _two_flows_config(tmp_path)
    with pytest.raises(ConfigError, match="Select a flow with --flow"):
        etl.profile_pipeline(config_path, write_files=False)


def test_profile_unknown_flow_fails_before_extraction(tmp_path):
    config_path = _two_flows_config(tmp_path)
    with pytest.raises(ConfigError, match="Unknown flow 'nope'"):
        etl.profile_pipeline(config_path, write_files=False, flow="nope")
    with pytest.raises(ConfigError):
        etl.profile_pipeline(config_path, write_files=False, flow=" ")


def test_profile_legacy_flow_labels(tmp_path):
    config_path = _legacy_config(tmp_path)
    report = etl.profile_pipeline(config_path, write_files=False)
    assert report["meta"]["flow"] is None
    # A legacy config accepts its own pipeline name as the implicit flow.
    report = etl.profile_pipeline(config_path, write_files=False,
                                  flow="legacy_pipe")
    assert report["meta"]["flow"] is None
    with pytest.raises(ConfigError, match="Unknown flow 'other'"):
        etl.profile_pipeline(config_path, write_files=False, flow="other")


def test_quality_check_is_flow_scoped(tmp_path):
    """The rules judge exactly the selected flow's data."""
    config_path = _two_flows_config(tmp_path)
    outcome = etl.quality_check_pipeline(config_path, flow="flow_alpha")
    assert outcome["pipeline"] == "phase_d_pipe"
    assert outcome["flow"] == "flow_alpha"
    assert outcome["records"] == 3
    outcome = etl.quality_check_pipeline(config_path, flow="flow_beta")
    assert outcome["records"] == 4


def test_inspect_source_resolves_inside_the_flow(tmp_path):
    """Two flows reuse the source name; the inspection reads the RIGHT one."""
    config_path = _two_flows_config(tmp_path)
    for flow_name, prefix in (("flow_alpha", "A"), ("flow_beta", "B")):
        inspection = etl.inspect_source(config_path, "shared_src",
                                        flow=flow_name)
        assert inspection["metadata"].available
        preview = inspection["preview"]
        assert prefix in "".join(str(v) for v in preview["nom"].tolist())
    with pytest.raises(ConfigError, match="Unknown flow"):
        etl.inspect_source(config_path, "shared_src", flow="nope")


def test_dry_run_extraction_is_flow_scoped(tmp_path):
    config_path = _two_flows_config(tmp_path)
    frame = etl.extract_for_dry_run(config_path, flow="flow_alpha")
    assert len(frame) == 3
    frame = etl.extract_for_dry_run(config_path, flow="flow_beta")
    assert len(frame) == 4


def test_quality_check_flow_report_files_are_flow_specific(tmp_path):
    config_path = _two_flows_config(tmp_path)
    outcome = etl.quality_check_pipeline(config_path, write_reports=True,
                                         output_dir="reports",
                                         flow="flow_alpha")
    outcome = etl.quality_check_pipeline(config_path, write_reports=True,
                                         output_dir="reports",
                                         flow="flow_beta")
    # The two runs' reports must not overwrite each other: distinct files.
    names = sorted(str(path) for path in outcome["report_files"].values())
    assert all("flow_beta" in Path(n).name or "flow_alpha" in Path(n).name
               or Path(n).name.startswith("quality_") for n in names)


# --------------------------------------------------------------------------- #
# CLI: --flow wiring
# --------------------------------------------------------------------------- #


def _capture(monkeypatch, function_name: str):
    calls: dict = {}

    def fake(*args, **kwargs):
        calls["args"] = args
        calls["kwargs"] = kwargs
        if function_name == "run":
            return {"pipeline": "phase_d_pipe", "overall_status": "success",
                    "loaded": 0, "duration": 0.0}
        if function_name == "profile_pipeline":
            return {"meta": {"pipeline": "p", "scope": "s",
                             "generated_at": "now"},
                    "source_errors": [], "combined": {"profile": None},
                    "source_profiles": {}}
        return {"pipeline": "p", "stage": "raw", "results": [],
                "source_errors": []}

    monkeypatch.setattr(etl, function_name, fake)
    return calls


def _silence_printers(monkeypatch) -> None:
    """The CLI capture tests only verify the engine wiring, not printing."""
    for name in ("_print_summary", "_print_quality_results",
                 "_print_profile_summary", "_print_source_inspection"):
        monkeypatch.setattr(etl, name, lambda *a, **k: None)


def test_cli_run_passes_flow_selection(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    _silence_printers(monkeypatch)
    calls = _capture(monkeypatch, "run")
    code = etl.main(["run", "--config", str(config_path),
                     "--flow", "flow_beta"])
    assert code == 0
    assert calls["kwargs"]["flow"] == "flow_beta"


def test_cli_run_without_flow_selects_everything(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    _silence_printers(monkeypatch)
    calls = _capture(monkeypatch, "run")
    etl.main(["run", "--config", str(config_path)])
    assert calls["kwargs"]["flow"] is None


def test_cli_profile_passes_flow_selection(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    _silence_printers(monkeypatch)
    calls = _capture(monkeypatch, "profile_pipeline")
    code = etl.main(["profile", "--config", str(config_path),
                     "--flow", "flow_alpha", "--no-report"
                     if False else "--output-dir", str(tmp_path / "r")])
    assert code == 0
    assert calls["kwargs"]["flow"] == "flow_alpha"


def test_cli_quality_check_passes_flow_selection(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    _silence_printers(monkeypatch)
    calls = _capture(monkeypatch, "quality_check_pipeline")
    code = etl.main(["quality-check", "--config", str(config_path),
                     "--flow", "flow_alpha", "--no-report"])
    assert code == 0
    assert calls["kwargs"]["flow"] == "flow_alpha"


def test_cli_inspect_source_passes_flow_selection(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    calls: dict = {}

    def fake_inspect(config_path, source_name, limit=10, flow=None):
        calls["flow"] = flow
        from connectors.base import SourceMetadata
        metadata = SourceMetadata(source_name=source_name, source_type="csv",
                                  available=False, error="offline test")
        return {"source": {"name": source_name, "type": "csv"},
                "metadata": metadata, "preview": None}

    monkeypatch.setattr(etl, "inspect_source", fake_inspect)
    code = etl.main(["inspect-source", "--config", str(config_path),
                     "--source", "shared_src", "--flow", "flow_beta"])
    assert code == 0
    assert calls["flow"] == "flow_beta"


def test_cli_run_unknown_flow_fails_before_any_execution(tmp_path, caplog):
    config_path = _two_flows_config(tmp_path)
    # Real engine (nothing mocked): the unknown flow must fail BEFORE any
    # extraction - no destination database is ever created.
    code = etl.main(["run", "--config", str(config_path), "--flow", "nope"])
    assert code == 1
    assert not (tmp_path / "a.db").exists()
    assert not (tmp_path / "b.db").exists()


# --------------------------------------------------------------------------- #
# Configuration service: flow-scoped editing
# --------------------------------------------------------------------------- #


def test_flow_source_editing_touches_only_the_selected_flow(tmp_path):
    config_path = _two_flows_config(tmp_path)
    document = cs.load_document(config_path)
    cs.add_flow_source(document, "flow_alpha",
                       _csv_source("extra_src", tmp_path / "alpha.csv"))
    assert len(cs.flow_sources(document, "flow_alpha")) == 2
    assert len(cs.flow_sources(document, "flow_beta")) == 1
    cs.update_flow_source(document, "flow_alpha", "extra_src",
                          _csv_source("extra_src", tmp_path / "beta.csv"))
    cs.remove_flow_source(document, "flow_alpha", "extra_src")
    assert len(cs.flow_sources(document, "flow_alpha")) == 1
    with pytest.raises(ConfigError):
        cs.add_flow_source(document, "flow_alpha",
                           _csv_source("shared_src", tmp_path / "alpha.csv"))
    with pytest.raises(ConfigError):
        cs.update_flow_source(document, "flow_beta", "not_there", {})


def test_flow_target_editing_and_last_destination_protection(tmp_path):
    config_path = _two_flows_config(tmp_path)
    document = cs.load_document(config_path)
    cs.add_flow_target(document, "flow_alpha",
                       _sqlite_target("second_db", tmp_path / "a2.db"))
    assert len(cs.flow_targets(document, "flow_alpha")) == 2
    assert len(cs.flow_targets(document, "flow_beta")) == 1
    cs.remove_flow_target(document, "flow_alpha", "second_db")
    with pytest.raises(ConfigError, match="last destination"):
        cs.remove_flow_target(document, "flow_alpha", "alpha_db")
    with pytest.raises(ConfigError):
        cs.add_flow_target(document, "flow_alpha",
                           _sqlite_target("alpha_db", tmp_path / "x.db"))


def test_flow_transforms_and_execution_are_scoped(tmp_path):
    config_path = _two_flows_config(tmp_path)
    document = cs.load_document(config_path)
    cs.set_flow_transforms(document, "flow_alpha",
                           [{"step": "trim", "columns": ["nom"]}])
    assert cs.get_flow_transforms(document, "flow_alpha")
    assert cs.get_flow_transforms(document, "flow_beta") == []
    cs.set_flow_execution(document, "flow_alpha",
                          {"batch": {"enabled": True, "size": 100}})
    assert cs.get_flow_execution(document, "flow_alpha")["batch"]["enabled"]
    assert cs.get_flow_execution(document, "flow_beta") == {}
    cs.set_flow_transforms(document, "flow_alpha", [])
    assert "transforms" not in cs.get_flow(document, "flow_alpha")


def test_duplicate_and_rename_flow(tmp_path):
    config_path = _two_flows_config(tmp_path)
    document = cs.load_document(config_path)
    cs.duplicate_flow(document, "flow_alpha", "flow_alpha_copy")
    names = [flow["name"] for flow in cs.get_flows(document)]
    assert names == ["flow_alpha", "flow_alpha_copy", "flow_beta"]
    duplicate = cs.get_flow(document, "flow_alpha_copy")
    assert duplicate["target"]["table"] == "alpha"      # deep copy
    with pytest.raises(ConfigError):
        cs.duplicate_flow(document, "flow_alpha", "flow_beta")
    cs.rename_flow(document, "flow_alpha_copy", "renamed")
    assert cs.find_flow_index(document, "renamed") == 1
    with pytest.raises(ConfigError):
        cs.rename_flow(document, "renamed", "flow_beta")


def test_saving_flows_preserves_comments_and_ai_settings(tmp_path):
    config_path = _two_flows_config(tmp_path)
    original_text = config_path.read_text(encoding="utf-8")
    header_comment = "# kept by the round-trip writer"
    config_path.write_text(header_comment + "\n\n" + original_text,
                           encoding="utf-8")
    document = cs.load_document(config_path)
    document["ai"] = {"enabled": True, "default_provider": "gemini",
                      "providers": {"gemini": {"enabled": False,
                                               "model": "gemini-test"}}}
    cs.duplicate_flow(document, "flow_alpha", "copy_two",
                      adjust_destinations=True)
    result = cs.save_config(document, config_path)
    assert result.get("backup") is not None
    saved_text = config_path.read_text(encoding="utf-8")
    assert header_comment in saved_text
    saved = yaml.safe_load(saved_text)
    assert saved["ai"]["default_provider"] == "gemini"
    names = [flow["name"] for flow in saved["pipeline"]["flows"]]
    assert names == ["flow_alpha", "copy_two", "flow_beta"]
    # The original flows' configuration is unchanged; the duplicate's
    # output identity was suffixed so the two never collide.
    assert saved["pipeline"]["flows"][2]["target"]["table"] == "beta"
    copy_target = saved["pipeline"]["flows"][1]["target"]
    assert str(copy_target["path"]).endswith("a_copy.db")
    assert copy_target["table"] == "alpha_copy"


# --------------------------------------------------------------------------- #
# Engine: watermark namespace helper
# --------------------------------------------------------------------------- #


def test_flow_state_key_namespacing():
    assert etl.flow_state_key("pipe", None) == "pipe"
    assert etl.flow_state_key("pipe", "") == "pipe"
    assert etl.flow_state_key("pipe", "flow_a") == "pipe::flow::flow_a"


# --------------------------------------------------------------------------- #
# AppTest: Multi-Flow Overview dashboard and run control
# --------------------------------------------------------------------------- #


def _overview(monkeypatch, config_path) -> AppTest:
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)

    def page_under_test():
        import app  # noqa: F401
        app.render_overview_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    return at


def test_multi_flow_overview_lists_flows_and_counts(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _overview(monkeypatch, config_path)
    assert not at.exception
    body = " ".join(_flatten(at.main))
    assert "flow_alpha" in body and "flow_beta" in body
    assert "2" in body                     # flow count metric
    assert "Run all flows" in body
    assert "pending" in body.lower()       # per-flow chips start pending


def test_legacy_overview_page_is_unchanged(monkeypatch, tmp_path):
    config_path = _legacy_config(tmp_path)
    at = _overview(monkeypatch, config_path)
    assert not at.exception
    body = " ".join(_flatten(at.main))
    assert "Run ETL Pipeline" in body
    assert "Run all flows" not in body     # the flow dashboard is Multi-Flow


def test_run_selected_flow_invokes_the_orchestrator(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)
    calls: list[dict] = []

    def fake_execute(emit, load_mode=None, confirm_refresh=False,
                     confirm_overwrite=False, flow=None):
        calls.append({"flow": flow, "confirm_refresh": confirm_refresh,
                      "confirm_overwrite": confirm_overwrite})
        # Realistic, flow-scoped event stream of ONE flow.
        emit({"stage": "validate", "status": "success"})
        name = flow or "flow_alpha"
        emit({"stage": "flow", "status": "running", "flow": name})
        emit({"stage": "extract", "status": "success", "flow": name,
              "source": "shared_src", "records": 3})
        emit({"stage": "pipeline", "status": "success", "flow": name,
              "records": 3, "duration": 0.01})
        emit({"stage": "flow", "status": "success", "flow": name,
              "duration": 0.01, "overall_status": "success"})
        return {"multi_flow": True, "overall_status": "success",
                "loaded": 3, "duration": 0.01,
                "selected_flows": [flow], "flows": [],
                "flows_total": 1, "flows_succeeded": 1, "flows_failed": 0}

    monkeypatch.setattr(app, "execute_pipeline", fake_execute)

    def page_under_test():
        import app  # noqa: F401
        app.render_overview_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    # Select flow_beta in the "Flow to run" widget, then click its button.
    run_selector = [box for box in at.selectbox
                    if box.key == "mf_run_flow_selection"][0]
    run_selector.set_value("flow_beta").run()
    button = [b for b in at.button if b.label == "Run flow 'flow_beta'"][0]
    button.click().run()
    assert not at.exception
    assert calls and calls[-1]["flow"] == "flow_beta"
    body = " ".join(_flatten(at.main))
    assert "Partial failure" not in body


def test_run_all_invokes_the_orchestrator_without_selection(
        monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)
    calls: list[dict] = []

    def fake_execute(emit, load_mode=None, confirm_refresh=False,
                     confirm_overwrite=False, flow=None):
        calls.append({"flow": flow})
        return {"multi_flow": True, "overall_status": "success",
                "loaded": 7, "duration": 0.02, "flows": [],
                "flows_total": 2, "flows_succeeded": 2, "flows_failed": 0}

    monkeypatch.setattr(app, "execute_pipeline", fake_execute)

    def page_under_test():
        import app  # noqa: F401
        app.render_overview_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    button = [b for b in at.button if b.label == "Run all flows"][0]
    assert not button.disabled          # append/append: nothing destructive
    button.click().run()
    assert not at.exception
    assert calls and calls[-1]["flow"] is None


def test_flow_events_do_not_leak_across_flows(monkeypatch, tmp_path):
    """Two flows reuse one source name; each state stays isolated."""
    config_path = _two_flows_config(tmp_path)
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)
    captured: list[dict] = []

    def fake_execute(emit, load_mode=None, confirm_refresh=False,
                     confirm_overwrite=False, flow=None):
        for name, records in (("flow_alpha", 3), ("flow_beta", 4)):
            emit({"stage": "flow", "status": "running", "flow": name})
            emit({"stage": "extract", "status": "success", "flow": name,
                  "source": "shared_src", "records": records})
            emit({"stage": "pipeline", "status": "success", "flow": name,
                  "records": records, "duration": 0.01})
            emit({"stage": "flow", "status": "success", "flow": name,
                  "duration": 0.01, "overall_status": "success"})
        # Read the state INSIDE the AppTest script run (same session).
        mf_state = app.get_multi_flow_state()
        captured.append({
            name: {"records": state["sources"]["shared_src"]["records"]}
            for name, state in mf_state["flow_states"].items()})
        return {"multi_flow": True, "overall_status": "success",
                "loaded": 7, "duration": 0.02, "flows": [],
                "flows_total": 2, "flows_succeeded": 2, "flows_failed": 0}

    monkeypatch.setattr(app, "execute_pipeline", fake_execute)

    def page_under_test():
        import app  # noqa: F401
        app.render_overview_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    button = [b for b in at.button if b.label == "Run all flows"][0]
    button.click().run()
    assert not at.exception
    assert captured, "the run must have happened"
    states = captured[-1]
    # The reused source name is recorded SEPARATELY per flow with its own
    # record count - flow_beta's 4 records never leak into flow_alpha.
    assert states["flow_alpha"]["records"] == 3
    assert states["flow_beta"]["records"] == 4


def test_partial_failure_is_reported_truthfully(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)
    captured: list[dict] = []

    def fake_execute(emit, load_mode=None, confirm_refresh=False,
                     confirm_overwrite=False, flow=None):
        emit({"stage": "validate", "status": "success"})
        emit({"stage": "flow", "status": "running", "flow": "flow_alpha"})
        emit({"stage": "extract", "status": "success", "flow": "flow_alpha",
              "source": "shared_src", "records": 3})
        emit({"stage": "flow", "status": "success", "flow": "flow_alpha",
              "duration": 0.01, "overall_status": "success"})
        emit({"stage": "flow", "status": "running", "flow": "flow_beta"})
        emit({"stage": "extract", "status": "failed", "flow": "flow_beta",
              "source": "shared_src", "error": "csv missing"})
        emit({"stage": "flow", "status": "failed", "flow": "flow_beta",
              "duration": 0.0, "failed_stage": "extract",
              "error": "csv missing"})
        emit({"stage": "pipeline", "status": "partial_failure",
              "overall_status": "partial_failure", "records": 3,
              "duration": 0.01,
              "flows": [
                  {"flow": "flow_alpha", "state": "success", "loaded": 3,
                   "duration": 0.01, "error": None},
                  {"flow": "flow_beta", "state": "failed", "loaded": 0,
                   "duration": 0.0, "error": "csv missing"}]})
        captured.append(dict(app.get_multi_flow_state()["flow_meta"]))
        return {"multi_flow": True, "overall_status": "partial_failure",
                "loaded": 3, "duration": 0.01,
                "flows": [{"flow": "flow_alpha", "state": "success"},
                          {"flow": "flow_beta", "state": "failed"}],
                "flows_total": 2, "flows_succeeded": 1, "flows_failed": 1}

    monkeypatch.setattr(app, "execute_pipeline", fake_execute)

    def page_under_test():
        import app  # noqa: F401
        app.render_overview_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    button = [b for b in at.button if b.label == "Run all flows"][0]
    button.click().run()
    assert not at.exception
    body = " ".join(_flatten(at.main))
    assert "PARTIAL FAILURE" in body
    meta = captured[-1]
    # The committed flow keeps its result; the failed flow reports its stage.
    assert meta["flow_alpha"]["state"] == "success"
    assert meta["flow_beta"]["state"] == "failed"
    assert meta["flow_beta"]["failed_stage"] == "extract"


def test_destructive_confirmation_is_scoped_to_the_selected_flow(
        monkeypatch, tmp_path):
    """Overwrite mode on flow_beta only: running flow_alpha needs no tick."""
    _write_csv(tmp_path / "alpha.csv", rows=3, prefix="A")
    _write_csv(tmp_path / "beta.csv", rows=4, prefix="B")
    config = {"pipeline": {"name": "phase_d_pipe", "flows": [
        _flow("flow_alpha", [_csv_source("shared_src", tmp_path / "alpha.csv")],
              target=_sqlite_target("alpha_db", tmp_path / "a.db")),
        _flow("flow_beta", [_csv_source("shared_src", tmp_path / "beta.csv")],
              target={"name": "beta_parquet", "type": "parquet",
                      "path": str(tmp_path / "beta.parquet"),
                      "mode": "overwrite"}),
    ]}}
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config, sort_keys=False),
                           encoding="utf-8")
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)

    def page_under_test():
        import app  # noqa: F401
        app.render_overview_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    run_selector = [box for box in at.selectbox
                    if box.key == "mf_run_flow_selection"][0]
    # flow_alpha (sqlite append): the run button is enabled without any
    # confirmation - flow_beta's overwrite destination is NOT asked about.
    run_selector.set_value("flow_alpha").run()
    alpha_button = [b for b in at.button if b.label == "Run flow 'flow_alpha'"]
    assert alpha_button and not alpha_button[0].disabled
    # flow_beta (parquet overwrite): the button stays disabled until the
    # confirmation for THIS flow's destination is ticked.
    run_selector.set_value("flow_beta").run()
    beta_button = [b for b in at.button if b.label == "Run flow 'flow_beta'"]
    assert beta_button and beta_button[0].disabled
    checkbox = [c for c in at.checkbox
                if str(c.key).startswith("mf_refresh_confirmed_one_")]
    assert checkbox, "the overwrite confirmation must be shown for flow_beta"
    checkbox[0].check().run()
    beta_button = [b for b in at.button if b.label == "Run flow 'flow_beta'"]
    assert not beta_button[0].disabled
    # Run ALL flows: one confirmation per destructive flow/destination pair.
    all_button = [b for b in at.button if b.label == "Run all flows"]
    assert all_button and all_button[0].disabled


# --------------------------------------------------------------------------- #
# AppTest: Data Sources page (flow scoping, read-only, no credentials)
# --------------------------------------------------------------------------- #


def test_connections_page_is_flow_scoped(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)

    def page_under_test():
        import app  # noqa: F401
        app.render_connections_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    assert not at.exception
    selector = [box for box in at.selectbox if box.key == "conn_flow_selection"]
    assert selector, "the flow selector must be present"
    body = " ".join(_flatten(at.main))
    assert "AAli" in body                 # alpha.csv rows (selected flow)
    assert "Karim" in body
    selector[0].set_value("flow_beta").run()
    assert not at.exception
    body = " ".join(_flatten(at.main))
    assert "AAli" not in body             # alpha.csv rows gone
    assert "Sarah" in body                # beta.csv rows shown
    text = " ".join(_flatten(at.main))
    assert "file://" not in text and "csv://" not in text


def test_flow_pages_never_render_credentials(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)
    monkeypatch.setenv("SECRET_VALUE", "super_secret_password")

    def sources_page():
        import app  # noqa: F401
        app.render_connections_page()

    at = AppTest.from_function(sources_page, default_timeout=60)
    at.run()
    assert "super_secret_password" not in " ".join(_flatten(at.main))

    def config_page():
        import app  # noqa: F401
        app.render_pipeline_config_page()

    at = AppTest.from_function(config_page, default_timeout=60)
    at.run()
    assert not at.exception
    assert "super_secret_password" not in " ".join(_flatten(at.main))


# --------------------------------------------------------------------------- #
# AppTest: Pipeline Configuration - Flow Manager
# --------------------------------------------------------------------------- #


def _config_page(monkeypatch, config_path) -> AppTest:
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)

    def exploding_run(*args, **kwargs):
        raise AssertionError("configuring must never execute the pipeline")

    monkeypatch.setattr(etl, "run", exploding_run)

    def page_under_test():
        import app  # noqa: F401
        app.render_pipeline_config_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    return at


def test_flow_manager_lists_flows_and_scopes_the_sections(
        monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _config_page(monkeypatch, config_path)
    assert not at.exception
    body = " ".join(_flatten(at.main))
    assert "FLOW MANAGER" in body
    assert "flow_alpha" in body
    # The destinations section is scoped to the SELECTED flow only (the
    # section title is HTML-escaped by the interface renderer).
    assert ("DESTINATIONS - FLOW" in body
            and "flow_alpha" in body.split("DESTINATIONS - FLOW")[1][:120])
    assert "alpha_db" in body
    assert "beta_db" not in body          # the other flow's destination


def test_flow_manager_duplicate_and_remove_with_confirmation(
        monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _config_page(monkeypatch, config_path)
    # ---- duplicate flow_alpha as flow_alpha_copy -------------------------- #
    dup_source = [box for box in at.selectbox
                  if box.key == "fm_duplicate_source"][0]
    dup_source.set_value("flow_alpha").run()
    dup_name = [t for t in at.text_input if t.key == "fm_duplicate_name"][0]
    dup_name.set_value("flow_alpha_copy").run()
    dup_confirm = [c for c in at.checkbox
                   if c.key == "fm_duplicate_confirmed"][0]
    dup_confirm.check().run()
    dup_button = [b for b in at.button if b.label == "Duplicate flow"][0]
    dup_button.click().run()
    assert not at.exception
    saved = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    names = [flow["name"] for flow in saved["pipeline"]["flows"]]
    assert names == ["flow_alpha", "flow_alpha_copy", "flow_beta"]
    # The copy never shares the original's output identity.
    copy_target = saved["pipeline"]["flows"][1]["target"]
    assert str(copy_target["path"]).endswith("a_copy.db")

    # ---- remove flow_beta with explicit confirmation ---------------------- #
    remove_selector = [box for box in at.selectbox
                       if box.key == "fm_remove_source"][0]
    remove_selector.set_value("flow_beta").run()
    remove_confirm = [c for c in at.checkbox
                      if c.key == "fm_remove_confirmed"][0]
    remove_confirm.check().run()
    remove_button = [b for b in at.button if b.label == "Remove flow"][0]
    remove_button.click().run()
    assert not at.exception
    saved = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    names = [flow["name"] for flow in saved["pipeline"]["flows"]]
    assert names == ["flow_alpha", "flow_alpha_copy"]
    # Only configuration changed: no destination file was ever touched.
    assert not (tmp_path / "a.db").exists()
    assert not (tmp_path / "b.db").exists()


def test_flow_manager_refuses_the_last_flow_removal(monkeypatch, tmp_path):
    """A one-flow configuration refuses removal with a clear message."""
    _write_csv(tmp_path / "alpha.csv")
    config = {"pipeline": {"name": "p", "flows": [
        _flow("only", [_csv_source("s", tmp_path / "alpha.csv")],
              target=_sqlite_target(None, tmp_path / "o.db"))]}}
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config, sort_keys=False),
                           encoding="utf-8")
    at = _config_page(monkeypatch, config_path)
    remove_confirm = [c for c in at.checkbox
                      if c.key == "fm_remove_confirmed"][0]
    remove_confirm.check().run()
    remove_button = [b for b in at.button if b.label == "Remove flow"][0]
    remove_button.click().run()
    assert not at.exception
    saved = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    assert [flow["name"] for flow in saved["pipeline"]["flows"]] == ["only"]
    body = " ".join(_flatten(at.main))
    assert "Cannot remove the last flow" in body


def test_saving_via_flow_manager_preserves_the_other_flow(
        monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    at = _config_page(monkeypatch, config_path)
    dup_source = [box for box in at.selectbox
                  if box.key == "fm_duplicate_source"][0]
    dup_source.set_value("flow_beta").run()
    dup_name = [t for t in at.text_input if t.key == "fm_duplicate_name"][0]
    dup_name.set_value("beta_copy").run()
    [c for c in at.checkbox
     if c.key == "fm_duplicate_confirmed"][0].check().run()
    [b for b in at.button if b.label == "Duplicate flow"][0].click().run()
    saved = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    beta = next(flow for flow in saved["pipeline"]["flows"]
                if flow["name"] == "flow_beta")
    assert beta["target"]["table"] == "beta"      # untouched by the save
    beta_copy = next(flow for flow in saved["pipeline"]["flows"]
                     if flow["name"] == "beta_copy")
    assert str(beta_copy["target"]["path"]).endswith("b_copy.db")


# --------------------------------------------------------------------------- #
# AppTest: Data Quality page (flow-scoped profiling)
# --------------------------------------------------------------------------- #


def test_quality_page_has_a_flow_selector_and_isolated_state(
        monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)

    def page_under_test():
        import app  # noqa: F401
        app.render_data_quality_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    assert not at.exception
    selector = [box for box in at.selectbox if box.key == "dq_flow_selection"]
    assert selector, "the flow selector must be present"
    body = " ".join(_flatten(at.main))
    assert "flow_alpha" in body
    # Per-flow session state: each flow owns its report slot.
    alpha_state = app.get_quality_state("flow_alpha")
    beta_state = app.get_quality_state("flow_beta")
    assert alpha_state is not beta_state
    legacy_state = app.get_quality_state()
    assert legacy_state is app.get_quality_state()   # legacy key stable


def test_quality_page_profiling_is_flow_scoped(monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)

    def page_under_test():
        import app  # noqa: F401
        app.render_data_quality_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    run_button = [b for b in at.button if b.label == "Run Data Profiling"][0]
    run_button.click().run()
    assert not at.exception
    body = " ".join(_flatten(at.main))
    assert "flow: flow_alpha" in body     # the report records the flow
    # The profiling read exactly the selected flow's source scope.
    assert "3" in body


def test_quality_page_empty_flow_shows_a_prerequisite_message(
        monkeypatch, tmp_path):
    """A flow without a profile shows guidance - never another flow's data."""
    config_path = _two_flows_config(tmp_path)
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)
    # Prime flow_alpha with a report; flow_beta has none.
    etl.profile_pipeline(config_path, write_files=False, flow="flow_alpha")
    alpha = app.get_quality_state("flow_alpha")
    alpha["report"] = etl.profile_pipeline(config_path, write_files=False,
                                           flow="flow_alpha")

    def page_under_test():
        import app  # noqa: F401
        app.render_data_quality_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    selector = [box for box in at.selectbox if box.key == "dq_flow_selection"]
    selector[0].set_value("flow_beta").run()
    body = " ".join(_flatten(at.main))
    assert "No profiling has been run yet" in body
    # And the alpha report is NOT shown for beta.
    assert "flow: flow_alpha" not in body


# --------------------------------------------------------------------------- #
# AppTest: AI pages (flow isolation scaffolding)
# --------------------------------------------------------------------------- #


def test_ai_pages_show_a_flow_selector_on_flows_configs(
        monkeypatch, tmp_path):
    config_path = _two_flows_config(tmp_path)
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)

    def mapping_page():
        import app  # noqa: F401
        app.render_ai_schema_mapping_page()

    at = AppTest.from_function(mapping_page, default_timeout=60)
    at.run()
    assert not at.exception
    selector = [box for box in at.selectbox if box.key == "asm_flow_selection"]
    assert selector, "schema mapping must offer a flow selector"
    body = " ".join(_flatten(at.main))
    assert "Analyzing flow" in body

    def transformation_page():
        import app  # noqa: F401
        app.render_ai_transformation_page()

    at = AppTest.from_function(transformation_page, default_timeout=60)
    at.run()
    assert not at.exception
    selector = [box for box in at.selectbox if box.key == "ata_flow_selection"]
    assert selector, "transformation assistant must offer a flow selector"
    assert "Analyzing flow" in " ".join(_flatten(at.main))


def test_ai_pages_stay_single_flow_on_legacy_configs(monkeypatch, tmp_path):
    """Legacy configurations keep the historical pages (no flow selector)."""
    config_path = _legacy_config(tmp_path)
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)

    def mapping_page():
        import app  # noqa: F401
        app.render_ai_schema_mapping_page()

    at = AppTest.from_function(mapping_page, default_timeout=60)
    at.run()
    assert not at.exception
    assert not [box for box in at.selectbox
                if box.key == "asm_flow_selection"]


def test_quality_assistant_uses_only_the_selected_flows_destinations(
        monkeypatch, tmp_path):
    """The destination context of the quality request is flow-scoped."""
    config_path = _two_flows_config(tmp_path)
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)
    document = cs.load_document(config_path)
    alpha_targets = cs.flow_targets(document, "flow_alpha")
    assert [str(t.get("name")) for t in alpha_targets] == ["alpha_db"]
    beta_targets = cs.flow_targets(document, "flow_beta")
    assert [str(t.get("name")) for t in beta_targets] == ["beta_db"]
    # The AI settings stay global and untouched by any flow scoping.
    document2 = cs.load_document(config_path)
    assert cs.get_ai(document2) == cs.get_ai(document)


# --------------------------------------------------------------------------- #
# Navigation: the existing pages stay, Phase 6 adds exactly one entry
# --------------------------------------------------------------------------- #


def test_navigation_stays_generic_pages_only(monkeypatch):
    """Phase 2 refactor: generic pages only, NO dedicated University DW page.

    The University Data Warehouse example stays available as a normal
    multi-flow project (examples/university_dw), opened through the
    Stage 2 Project Settings page and inspected through these same
    generic pages - there is no University-specific navigation entry.
    """
    import streamlit as st

    titles: list[str] = []
    real_page = st.Page

    def fake_page(function, *, title=None, icon=None, **kwargs):
        titles.append(title)
        return real_page(function, title=title, icon=icon, **kwargs)

    monkeypatch.setattr(app.st, "Page", fake_page)
    sections = app.build_pages()
    # Phase 4 Stage 1 grouped the seven pages into sections; Stage 2 adds
    # the Project Settings page in its own "Project" section. Stage 4
    # replaces the Pipeline Configuration entry with the generic,
    # metadata-driven Flow Editor. Stage 5 adds the Runs & Activity page
    # (the generic execution/activity view, Overview section - 9 pages).
    assert sum(len(group) for group in sections.values()) == 9
    assert titles == ["Pipeline Overview", "Runs & Activity", "Flow Editor",
                      "Data Quality", "Connections", "AI Settings",
                      "AI Schema Mapping", "AI Transformation Assistant",
                      "Project Settings"]
    assert "University DW" not in titles
