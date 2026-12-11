"""Phase B tests: Multi-Flow configuration and validation.

Phase B introduces the optional ``pipeline.flows`` list: every flow is a
complete, independent pipeline section (its own sources, transforms,
destination configuration and execution settings) under a unique name.
Covered here:

- the new flows form validates end to end (per-flow sources, transforms,
  destinations, execution settings, normalization, env expansion);
- unique flow names, ambiguous legacy/flows mixtures and malformed flows
  are rejected with clear, flow-labelled messages;
- a LEGACY pipeline keeps loading, validating and RUNNING unchanged -
  without its YAML being rewritten - and is one implicit flow internally;
- the shared safety checks (duplicate output identity, source/destination
  file collisions) generalize across flows;
- the configuration service manages flows with its existing guarantees
  (round-trip comments, backups, atomic writes);
- Phase B is configuration-only: execution/profiling/inspection of a
  flows configuration is refused with a clear message;
- Phase A's per-source ``string_columns`` option keeps working inside
  flows (the combined Phase A + Phase B baseline).

All destinations are throwaway SQLite/Parquet objects in ``tmp_path`` -
no live service, no credential, no real database is touched.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

import pandas as pd
import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import config_service as cs  # noqa: E402
import etl  # noqa: E402
from connectors.base import ConfigError  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def _write_csv(path: Path, rows: int = 3) -> None:
    pd.DataFrame({
        "id": list(range(1, rows + 1)),
        "nom": [" Ali ", "Sarah", "Karim "] * ((rows + 2) // 3),
        "email": ["A@x.io", "sarah@x.io", "karim@x.io"] * ((rows + 2) // 3),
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


def _parquet_target(name: str | None, path: Path, **extra) -> dict:
    target = {"type": "parquet", "path": str(path),
              "mode": "overwrite", **extra}
    if name is not None:
        target = {"name": name, **target}
    return target


def _flow(name: str, sources: list[dict], target=None, targets=None,
          transforms=None, execution=None, **extra) -> dict:
    flow: dict = {"name": name, "sources": sources}
    if transforms is not None:
        flow["transforms"] = transforms
    if target is not None:
        flow["target"] = target
    if targets is not None:
        flow["targets"] = targets
    if execution is not None:
        flow["execution"] = execution
    flow.update(extra)
    return flow


def _flows_config(tmp_path: Path, flows: list[dict],
                  pipeline_extra: dict | None = None) -> dict:
    pipeline = {"name": "multi_flow_test", "flows": flows}
    if pipeline_extra:
        pipeline.update(pipeline_extra)
    return {"pipeline": pipeline}


def _validated(tmp_path, config: dict):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return etl.validate_config(etl.load_config(config_path), config_path)


# --------------------------------------------------------------------------- #
# Valid Multi-Flow configurations
# --------------------------------------------------------------------------- #


def test_two_independent_flows_are_valid(tmp_path):
    _write_csv(tmp_path / "a.csv")
    _write_csv(tmp_path / "b.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db")),
        _flow("load_b", [_csv_source("b_src", tmp_path / "b.csv")],
              targets=[_sqlite_target("b_dest", tmp_path / "b.db")]),
    ])
    normalized = _validated(tmp_path, config)
    flows = normalized["pipeline"]["flows"]
    assert [flow["name"] for flow in flows] == ["load_a", "load_b"]
    # Each flow carries its OWN normalized sources/destinations.
    assert flows[0]["sources"][0]["path"] == str(tmp_path / "a.csv")
    assert flows[1]["sources"][0]["path"] == str(tmp_path / "b.csv")
    assert flows[0]["targets"][0]["path"] == str(tmp_path / "a.db")
    assert flows[1]["targets"][0]["path"] == str(tmp_path / "b.db")
    # A 'targets'-list flow mirrors the legacy contract: 'target' points at
    # the first destination.
    assert flows[1]["target"]["name"] == "b_dest"


def test_every_flow_gets_normalized_execution_defaults(tmp_path):
    _write_csv(tmp_path / "a.csv")
    _write_csv(tmp_path / "b.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db"),
              execution={"batch": {"enabled": True, "size": 500},
                         "state_path": "state/a_watermarks.json"}),
        _flow("load_b", [_csv_source("b_src", tmp_path / "b.csv")],
              target=_sqlite_target(None, tmp_path / "b.db")),
    ])
    normalized = _validated(tmp_path, config)
    first, second = normalized["pipeline"]["flows"]
    assert first["execution"]["batch"] == {"enabled": True, "size": 500}
    # Defaults are filled in per flow, exactly like a pipeline section.
    assert second["execution"]["batch"] == {"enabled": False,
                                            "size": etl.DEFAULT_BATCH_SIZE}
    # Relative state paths resolve against the config directory, per flow.
    assert first["execution"]["state_path"] \
        == str(tmp_path / "state" / "a_watermarks.json")
    assert second["execution"]["state_path"] \
        == str(tmp_path / "state" / "watermarks.json")


def test_flow_transforms_are_validated_and_kept(tmp_path):
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db"),
              transforms=[{"step": "trim", "columns": ["nom"]}]),
    ])
    normalized = _validated(tmp_path, config)
    assert normalized["pipeline"]["flows"][0]["transforms"] \
        == [{"step": "trim", "columns": ["nom"]}]


def test_environment_variables_are_expanded_inside_flows(tmp_path,
                                                         monkeypatch):
    _write_csv(tmp_path / "a.csv")
    monkeypatch.setenv("PHASE_B_PG_DSN",
                       "postgresql+psycopg2://u:p@localhost/wh")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target={"type": "postgres", "dsn": "${PHASE_B_PG_DSN}",
                      "table": "dim_x", "mode": "append"}),
    ])
    normalized = _validated(tmp_path, config)
    dsn = normalized["pipeline"]["flows"][0]["target"]["dsn"]
    assert "${" not in dsn and "postgresql+psycopg2://u:p@localhost/wh" in dsn


def test_quality_and_ai_sections_stay_pipeline_level(tmp_path):
    """The quality section is shared configuration, also for flows."""
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(
        tmp_path,
        [_flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
               target=_sqlite_target(None, tmp_path / "a.db"))],
        pipeline_extra={"quality": {"checks": [
            {"name": "nom_required", "type": "not_null", "column": "nom",
             "severity": "error"}]}},
    )
    normalized = _validated(tmp_path, config)
    quality = normalized["pipeline"]["quality"]
    assert quality["enabled"] is True
    assert quality["checks"][0]["name"] == "nom_required"
    # ... and the flows stay untouched by it:
    assert normalized["pipeline"]["flows"][0]["name"] == "load_a"


# --------------------------------------------------------------------------- #
# Rejected Multi-Flow configurations
# --------------------------------------------------------------------------- #


def test_duplicate_flow_names_are_rejected(tmp_path):
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("same", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db")),
        _flow("same", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "b.db")),
    ])
    with pytest.raises(ConfigError, match="must be unique"):
        _validated(tmp_path, config)


def test_flow_without_name_is_rejected(tmp_path):
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db")),
    ])
    with pytest.raises(ConfigError, match="'name' is required"):
        _validated(tmp_path, config)


def test_empty_flows_list_is_rejected(tmp_path):
    config = _flows_config(tmp_path, [])
    with pytest.raises(ConfigError, match="non-empty list"):
        _validated(tmp_path, config)


def test_flows_not_a_list_is_rejected(tmp_path):
    config = _flows_config(tmp_path, [])
    config["pipeline"]["flows"] = {"name": "oops"}
    with pytest.raises(ConfigError, match="non-empty list"):
        _validated(tmp_path, config)


def test_flow_entry_not_a_mapping_is_rejected(tmp_path):
    config = _flows_config(tmp_path, ["load_a"])
    with pytest.raises(ConfigError, match="must be a mapping"):
        _validated(tmp_path, config)


def test_flow_without_destination_is_rejected(tmp_path):
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")]),
    ])
    with pytest.raises(ConfigError, match="Flow 'load_a'"):
        _validated(tmp_path, config)


def test_flow_with_target_and_targets_is_rejected(tmp_path):
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db"),
              targets=[_sqlite_target("b_dest", tmp_path / "b.db")]),
    ])
    with pytest.raises(ConfigError, match="ambiguous"):
        _validated(tmp_path, config)


def test_flow_without_sources_is_rejected(tmp_path):
    config = _flows_config(tmp_path, [
        _flow("load_a", [], target=_sqlite_target(None, tmp_path / "a.db")),
    ])
    with pytest.raises(ConfigError, match="Flow 'load_a'"):
        _validated(tmp_path, config)


def test_flow_unknown_option_is_rejected(tmp_path):
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db"),
              **{"sourcs": [{"typo": True}]}),
    ])
    with pytest.raises(ConfigError, match="unknown option"):
        _validated(tmp_path, config)


def test_flow_connector_semantics_are_enforced(tmp_path):
    """Destination/source connector checks run per flow (no duplication)."""
    _write_csv(tmp_path / "a.csv")
    # A Parquet destination refuses the 'append' mode inside a flow too.
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_parquet_target(None, tmp_path / "out.parquet",
                                     mode="append")),
    ])
    with pytest.raises(ConfigError, match="append"):
        _validated(tmp_path, config)
    # ... as does an unknown destination type:
    config["pipeline"]["flows"][0]["target"] = {"type": "oracle",
                                                "table": "x"}
    with pytest.raises(ConfigError, match="Flow 'load_a'"):
        _validated(tmp_path, config)


def test_flow_unknown_transform_step_is_rejected(tmp_path):
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db"),
              transforms=[{"step": "explode_everything"}]),
    ])
    with pytest.raises(ConfigError, match="unknown transformation"):
        _validated(tmp_path, config)


def test_flow_execution_section_is_validated(tmp_path):
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db"),
              execution={"batch": {"enabled": True, "size": 0}}),
    ])
    with pytest.raises(ConfigError,
                       match="Flow 'load_a'.execution.batch.size"):
        _validated(tmp_path, config)


def test_flow_retry_section_is_validated(tmp_path):
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db"),
              execution={"retries": {"max_attempts": 0}}),
    ])
    with pytest.raises(ConfigError,
                       match="Flow 'load_a'.execution.retries.max_attempts"):
        _validated(tmp_path, config)


@pytest.mark.parametrize("legacy_key", ["sources", "transforms", "target",
                                        "targets", "execution"])
def test_mixing_flows_with_legacy_keys_is_rejected(tmp_path, legacy_key):
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db")),
    ])
    config["pipeline"][legacy_key] = {"anything": True}
    with pytest.raises(ConfigError, match="ambiguous"):
        _validated(tmp_path, config)


def test_duplicate_destinations_within_one_flow_are_rejected(tmp_path):
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              targets=[_sqlite_target("dest_one", tmp_path / "same.db"),
                       _sqlite_target("dest_two", tmp_path / "same.db")]),
    ])
    with pytest.raises(ConfigError, match="same output identity"):
        _validated(tmp_path, config)


def test_two_flows_writing_the_same_file_are_rejected(tmp_path):
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "shared.db")),
        _flow("load_b", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "shared.db")),
    ])
    with pytest.raises(ConfigError,
                       match="Flows 'load_a' and 'load_b'"):
        _validated(tmp_path, config)


def test_flow_destination_overwriting_any_flow_source_is_rejected(tmp_path):
    """A flow's destination must not overwrite ANY flow's source file."""
    _write_csv(tmp_path / "a.csv")
    source_frame = pd.DataFrame({"id": [1]})
    source_frame.to_parquet(tmp_path / "b.parquet", index=False)
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db")),
        _flow("load_b", [{"name": "b_src", "type": "parquet",
                          "path": str(tmp_path / "b.parquet")}],
              target=_parquet_target(None, tmp_path / "b.parquet")),
    ])
    with pytest.raises(ConfigError, match="of flow 'load_b'"):
        _validated(tmp_path, config)


# --------------------------------------------------------------------------- #
# Backward compatibility (legacy configurations are never migrated)
# --------------------------------------------------------------------------- #


def _legacy_config(tmp_path: Path, **extra) -> dict:
    _write_csv(tmp_path / "a.csv")
    pipeline = {
        "name": "legacy_pipeline",
        "sources": [_csv_source("a_src", tmp_path / "a.csv")],
        "transforms": [{"step": "trim", "columns": ["nom"]}],
        "target": _sqlite_target(None, tmp_path / "legacy.db"),
    }
    pipeline.update(extra)
    return {"pipeline": pipeline}


def test_legacy_config_still_validates(tmp_path):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(_legacy_config(tmp_path)),
                           encoding="utf-8")
    normalized = etl.validate_config(etl.load_config(config_path),
                                     config_path)
    pipeline = normalized["pipeline"]
    # Every legacy key keeps its meaning for the engine:
    assert pipeline["sources"][0]["name"] == "a_src"
    assert pipeline["target"]["path"] == str(tmp_path / "legacy.db")
    assert pipeline["targets"][0]["path"] == str(tmp_path / "legacy.db")
    assert pipeline["transforms"][0]["step"] == "trim"


def test_legacy_yaml_file_is_never_rewritten_by_validation(tmp_path):
    """Loading/validating a legacy config does NOT migrate its structure."""
    raw = yaml.safe_dump(_legacy_config(tmp_path))
    config_path = tmp_path / "config.yaml"
    config_path.write_text(raw, encoding="utf-8")
    etl.validate_config(etl.load_config(config_path), config_path)
    assert config_path.read_text(encoding="utf-8") == raw
    assert "flows" not in yaml.safe_load(raw)["pipeline"]


def test_legacy_pipeline_is_one_implicit_flow_internally(tmp_path):
    normalized = _validated(tmp_path, _legacy_config(tmp_path))
    pipeline = normalized["pipeline"]
    flows = pipeline["flows"]
    assert len(flows) == 1
    implicit = flows[0]
    assert implicit["name"] == "legacy_pipeline"
    assert implicit["implicit"] is True
    # The implicit flow REFERENCES the very sections the engine consumes:
    assert implicit["sources"] is pipeline["sources"]
    assert implicit["transforms"] is pipeline["transforms"]
    assert implicit["target"] is pipeline["target"]
    assert implicit["targets"] is pipeline["targets"]
    assert implicit["execution"] is pipeline["execution"]


def test_legacy_multi_destination_pipeline_is_one_implicit_flow(tmp_path):
    """The Phase 3.7 'targets' form stays legacy (no rewrite) and works."""
    config = _legacy_config(
        tmp_path,
        targets=[_sqlite_target("dest_one", tmp_path / "one.db"),
                 _sqlite_target("dest_two", tmp_path / "two.db")])
    del config["pipeline"]["target"]
    normalized = _validated(tmp_path, config)
    pipeline = normalized["pipeline"]
    assert len(pipeline["targets"]) == 2
    assert len(pipeline["flows"]) == 1
    assert pipeline["flows"][0]["implicit"] is True
    assert len(pipeline["flows"][0]["targets"]) == 2


def test_legacy_pipeline_still_runs_end_to_end(tmp_path):
    """Phase B never touches the single-flow execution engine."""
    config = _legacy_config(tmp_path)
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    summary = etl.run(config_path, confirm_refresh=True,
                      confirm_overwrite=True)
    assert summary["overall_status"] == "success"
    assert summary["destinations"][0]["records_written"] == 3


def test_phase_a_string_columns_keeps_working_in_legacy_and_flows(tmp_path):
    """Combined baseline: the Phase A option survives inside both forms."""
    frame_path = tmp_path / "ids.csv"
    pd.DataFrame({"matricule": ["001", "0007", "INF001"]}).to_csv(
        frame_path, index=False, sep=";")
    # Legacy form:
    config = _legacy_config(tmp_path)
    config["pipeline"]["sources"][0]["string_columns"] = ["matricule"]
    normalized = _validated(tmp_path, config)
    source = normalized["pipeline"]["sources"][0]
    assert source["string_columns"] == ["matricule"]
    # ... and inside a flow:
    flows_config = _flows_config(tmp_path, [
        _flow("load_ids", [_csv_source("ids_src", frame_path,
                                       string_columns=["matricule"])],
              target=_sqlite_target(None, tmp_path / "ids.db")),
    ])
    normalized_flows = _validated(tmp_path, flows_config)
    flow_source = normalized_flows["pipeline"]["flows"][0]["sources"][0]
    assert flow_source["string_columns"] == ["matricule"]


# --------------------------------------------------------------------------- #
# Phase B is configuration-only: no execution, profiling or inspection
# --------------------------------------------------------------------------- #


def _write_flows_file(tmp_path: Path, config: dict) -> Path:
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return config_path


def _valid_flows_file(tmp_path: Path) -> Path:
    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db")),
    ])
    return _write_flows_file(tmp_path, config)


def test_run_executes_a_flows_configuration(tmp_path):
    """Phase C: a valid flows configuration is EXECUTED, not refused.

    The engine-level run() runs every configured flow sequentially and
    returns the aggregate summary (the detailed execution tests live in
    test_multi_flow_execution.py).
    """
    config_path = _valid_flows_file(tmp_path)
    summary = etl.run(config_path, confirm_refresh=True,
                      confirm_overwrite=True)
    assert summary["multi_flow"] is True
    assert summary["overall_status"] == "success"
    assert [result["flow"] for result in summary["flows"]] == ["load_a"]
    assert summary["flows"][0]["state"] == "success"


def test_profile_without_flow_refuses_a_flows_configuration(tmp_path):
    """Phase D: profiling a flows configuration requires --flow."""
    config_path = _valid_flows_file(tmp_path)
    with pytest.raises(ConfigError, match="Select a flow with --flow"):
        etl.profile_pipeline(config_path, output_dir=tmp_path / "reports")


def test_quality_check_without_flow_refuses_a_flows_configuration(tmp_path):
    config_path = _valid_flows_file(tmp_path)
    with pytest.raises(ConfigError, match="Select a flow with --flow"):
        etl.quality_check_pipeline(config_path)


def test_dry_run_extraction_without_flow_refuses_a_flows_configuration(
        tmp_path):
    config_path = _valid_flows_file(tmp_path)
    with pytest.raises(ConfigError, match="Select a flow with --flow"):
        etl.extract_for_dry_run(config_path)


def test_inspect_source_without_flow_refuses_a_flows_configuration(tmp_path):
    config_path = _valid_flows_file(tmp_path)
    with pytest.raises(ConfigError, match="Select a flow with --flow"):
        etl.inspect_source(config_path, "a_src")


def test_validate_config_cli_accepts_a_flows_configuration(tmp_path,
                                                           capsys):
    """validate-config works end to end and describes every flow."""
    config_path = _valid_flows_file(tmp_path)
    exit_code = etl.main(["validate-config", "--config", str(config_path)])
    assert exit_code == 0
    printed = capsys.readouterr().out
    assert "Flow 1  : load_a" in printed
    assert "Configuration is valid." in printed


def test_validate_config_cli_reports_flow_errors(tmp_path, caplog):
    """An invalid flows configuration exits 1 and reports the flow label."""
    import logging

    _write_csv(tmp_path / "a.csv")
    config = _flows_config(tmp_path, [
        _flow("load_a", [_csv_source("a_src", tmp_path / "a.csv")]),
    ])
    config_path = _write_flows_file(tmp_path, config)
    # The CLI logs the error (the console handler binds sys.stderr ONCE per
    # process, so a second capsys cannot observe it - caplog always can).
    with caplog.at_level(logging.ERROR, logger="smartetl"):
        assert etl.main(["validate-config", "--config",
                         str(config_path)]) == 1
    assert "Flow 'load_a'" in caplog.text


# --------------------------------------------------------------------------- #
# Configuration service: flows management with the existing guarantees
# --------------------------------------------------------------------------- #


@pytest.fixture
def config_path(tmp_path) -> Path:
    """A copy of the shipped (legacy) config.yaml in an isolated directory."""
    target = tmp_path / "config.yaml"
    shutil.copy(PROJECT_ROOT / "config.yaml", target)
    return target


def test_service_detects_the_configuration_form(config_path):
    document = cs.load_document(config_path)
    assert cs.uses_flows(document) is False
    assert cs.get_flows(document) == []
    cs.add_flow(document, {"name": "second_flow", "sources": [], "target":
                           {"type": "sqlite", "path": "outputs/x.db",
                            "table": "t", "mode": "append",
                            "create_if_missing": True}})
    assert cs.uses_flows(document) is True
    assert [flow["name"] for flow in cs.get_flows(document)] \
        == ["integration_clients", "second_flow"]


def test_add_flow_converts_legacy_structure_explicitly(config_path):
    """The legacy keys move INTO the first flow - never duplicated."""
    document = cs.load_document(config_path)
    pipeline = document["pipeline"]
    legacy_sources = pipeline["sources"]
    legacy_target = pipeline["target"]
    cs.add_flow(document, {"name": "extra_flow", "sources":
                           [{"name": "extra_csv", "type": "csv",
                             "path": "clients.csv", "separator": ";"}],
                           "target": {"type": "sqlite",
                                      "path": "outputs/extra.db",
                                      "table": "extra", "mode": "append",
                                      "create_if_missing": True}})
    # Legacy keys are gone from the pipeline level ...
    for key in ("sources", "transforms", "target", "execution"):
        assert key not in pipeline
    # ... and live inside the first (implicit-name) flow (deep-copied, so
    # the document keeps no aliasing between the two levels):
    flows = pipeline["flows"]
    assert len(flows) == 2
    first, second = flows
    assert first["name"] == "integration_clients"
    assert first["sources"] == legacy_sources
    assert first["target"] == legacy_target
    assert second["name"] == "extra_flow"
    # The whole document still validates (nothing invalid can be saved).
    assert cs.validate_document(document, config_path) == []


def test_add_flow_rejects_duplicates_and_empty_names(config_path):
    document = cs.load_document(config_path)
    flow = {"name": "x", "sources":
            [{"name": "s", "type": "csv", "path": "clients.csv"}],
            "target": {"type": "sqlite", "path": "outputs/x.db",
                       "table": "t", "mode": "append"}}
    cs.add_flow(document, dict(flow))
    with pytest.raises(ConfigError, match="must be unique"):
        cs.add_flow(document, dict(flow))
    with pytest.raises(ConfigError, match="non-empty 'name'"):
        cs.add_flow(document, {"name": "  ", "sources": []})


def test_update_flow_replaces_in_place_and_renames(config_path):
    document = cs.load_document(config_path)
    cs.add_flow(document, {"name": "flow_a", "sources":
                           [{"name": "s", "type": "csv",
                             "path": "clients.csv"}],
                           "target": {"type": "sqlite",
                                      "path": "outputs/a.db",
                                      "table": "t", "mode": "append"}})
    cs.update_flow(document, "flow_a", {"name": "flow_b", "sources":
                                        [{"name": "s", "type": "csv",
                                          "path": "clients.csv"}],
                                        "target": {"type": "sqlite",
                                                   "path": "outputs/b.db",
                                                   "table": "t",
                                                   "mode": "append"}})
    names = [flow["name"] for flow in cs.get_flows(document)]
    assert names == ["integration_clients", "flow_b"]
    assert cs.find_flow_index(document, "flow_b") == 1
    assert cs.find_flow_index(document, "flow_a") is None


def test_update_flow_rejects_unknown_and_duplicate_names(config_path):
    document = cs.load_document(config_path)
    flow = {"name": "flow_a", "sources":
            [{"name": "s", "type": "csv", "path": "clients.csv"}],
            "target": {"type": "sqlite", "path": "outputs/a.db",
                       "table": "t", "mode": "append"}}
    cs.add_flow(document, dict(flow))
    with pytest.raises(ConfigError, match="No flow named"):
        cs.update_flow(document, "missing", dict(flow))
    with pytest.raises(ConfigError, match="must be unique"):
        cs.update_flow(document, "flow_a", dict(flow, name="integration_clients"))
    with pytest.raises(ConfigError, match="non-empty 'name'"):
        cs.update_flow(document, "flow_a", dict(flow, name=""))


def test_remove_flow_and_last_flow_protection(config_path):
    document = cs.load_document(config_path)
    flow = {"name": "flow_a", "sources":
            [{"name": "s", "type": "csv", "path": "clients.csv"}],
            "target": {"type": "sqlite", "path": "outputs/a.db",
                       "table": "t", "mode": "append"}}
    cs.add_flow(document, dict(flow))
    cs.add_flow(document, dict(flow, name="flow_b",
                               target=dict(flow["target"],
                                           path="outputs/b.db")))
    with pytest.raises(ConfigError, match="No flow named"):
        cs.remove_flow(document, "missing")
    cs.remove_flow(document, "flow_a")
    assert [f["name"] for f in cs.get_flows(document)] \
        == ["integration_clients", "flow_b"]
    cs.remove_flow(document, "integration_clients")
    # Only ONE flow remains - it cannot be removed (a pipeline without any
    # flow cannot run); the user would have to edit config.yaml directly.
    with pytest.raises(ConfigError, match="Cannot remove the last flow"):
        cs.remove_flow(document, "flow_b")
    assert [f["name"] for f in cs.get_flows(document)] == ["flow_b"]
    assert cs.validate_document(document, config_path) == []


def test_flow_edits_save_with_comments_backups_and_atomicity(config_path):
    """Round-trip comments, backup and atomic write keep working (Phase B)."""
    document = cs.load_document(config_path)
    original_text = config_path.read_text(encoding="utf-8")
    cs.add_flow(document, {"name": "flow_a", "sources":
                           [{"name": "s", "type": "csv",
                             "path": "clients.csv"}],
                           "target": {"type": "sqlite",
                                      "path": "outputs/a.db",
                                      "table": "t", "mode": "append"}})
    result = cs.save_config(document, config_path)
    # Timestamped backup of the previous file was created ...
    assert result["backup"] and Path(result["backup"]).is_file()
    assert Path(result["backup"]).read_text(encoding="utf-8") \
        == original_text
    # ... and the saved file keeps the file header and inner comments:
    text = config_path.read_text(encoding="utf-8")
    assert "# SmartETL - Phase 1 pipeline configuration." in text
    assert "flows:" in text
    # A fresh load validates the flows configuration.
    assert cs.validate_document(cs.load_document(config_path),
                                config_path) == []


def test_service_get_flows_returns_deep_copies(config_path):
    document = cs.load_document(config_path)
    cs.add_flow(document, {"name": "flow_a", "sources":
                           [{"name": "s", "type": "csv",
                             "path": "clients.csv"}],
                           "target": {"type": "sqlite",
                                      "path": "outputs/a.db",
                                      "table": "t", "mode": "append"}})
    flows = cs.get_flows(document)
    flows[0]["name"] = "mutated"
    assert cs.get_flows(document)[0]["name"] == "integration_clients"


# --------------------------------------------------------------------------- #
# Architecture invariants
# --------------------------------------------------------------------------- #


def test_connector_registries_are_untouched_by_phase_b():
    """Phase B preserves the source/destination registries as they were."""
    from connectors.registry import DESTINATION_CONNECTORS, SOURCE_CONNECTORS
    assert set(SOURCE_CONNECTORS) == {
        "csv", "json", "excel", "parquet", "mysql", "postgres", "sqlite",
        "mongodb"}
    assert set(DESTINATION_CONNECTORS) == {
        "postgres", "sqlite", "duckdb", "parquet"}
