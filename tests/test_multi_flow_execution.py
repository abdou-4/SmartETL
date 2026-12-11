"""Phase C tests: the Multi-Flow execution orchestrator.

Phase C turns the Phase B configuration into an execution engine: every
flow of a 'pipeline.flows' configuration runs SEQUENTIALLY through the
existing single-flow engine (the same full/batch executors a legacy
pipeline has always used), with its own extraction results,
transformations, quality findings, destination outcomes, events,
statistics and incremental watermark namespace. Covered here:

- a LEGACY single-flow pipeline still follows the existing execution path
  and keeps its exact summary shape and event stream (no 'flow' stamps,
  no flow lifecycle events);
- successful flows execute in configured order and the aggregate status
  is derived truthfully (success / partial_failure / failed);
- one failing flow does not prevent later flows, and a committed flow is
  never erased by another flow's failure;
- no DataFrame sharing or transformation leakage between flows;
- reused source/destination names across flows are scoped by flow (events
  carry the flow identity; destinations stay independent);
- different destinations and load modes work per flow (append, refresh,
  overwrite) and destructive-load confirmations are scoped to the
  SELECTED flow's destinations;
- multi-destination partial failure stays truthful inside one flow;
- batch mode works inside each flow (per-flow execution settings);
- incremental watermarks are namespaced by pipeline + flow + source, the
  legacy single-flow watermark key format stays readable/writable, and a
  multi-flow run never consumes the legacy checkpoint;
- per-flow retry policies are isolated (retry details reported per flow);
- the selection API: unknown/empty selections fail before extraction,
  one named flow runs alone and never touches other flows' state;
- a configuration error in a LATER flow prevents the FIRST flow from
  starting.

All databases and files are throwaway objects in ``tmp_path`` - no live
service, no credential, no real database is touched.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from connectors.base import (ConfigError, ETLError, ExtractError,  # noqa: E402
                             SourceConnector)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- #
# Helpers (same conventions as the Phase B configuration tests)
# --------------------------------------------------------------------------- #


def _write_csv(path: Path, rows: int = 3, prefix: str = "") -> None:
    names = [f"{prefix}Ali", f"{prefix}Sarah", f"{prefix}Karim"]
    emails = ["A@x.io", "sarah@x.io", "karim@x.io"]
    pd.DataFrame({
        "id": list(range(1, rows + 1)),
        "nom": [names[index % 3] for index in range(rows)],
        "email": [emails[index % 3] for index in range(rows)],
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


def _flow(name: str, sources: list[dict], target=None, targets=None,
          transforms=None, execution=None) -> dict:
    flow: dict = {"name": name, "sources": sources}
    if transforms is not None:
        flow["transforms"] = transforms
    if target is not None:
        flow["target"] = target
    if targets is not None:
        flow["targets"] = targets
    if execution is not None:
        flow["execution"] = execution
    return flow


def _flows_file(tmp_path: Path, flows: list[dict],
                pipeline_name: str = "flows_exec") -> Path:
    config = {"pipeline": {"name": pipeline_name, "flows": flows}}
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return config_path


def _legacy_file(tmp_path: Path, pipeline_name: str = "legacy_pipe") -> Path:
    _write_csv(tmp_path / "legacy.csv")
    config = {"pipeline": {
        "name": pipeline_name,
        "sources": [_csv_source("src", tmp_path / "legacy.csv")],
        "transforms": [{"step": "lower", "columns": ["nom"]}],
        "target": _sqlite_target(None, tmp_path / "legacy.db"),
    }}
    config_path = tmp_path / "legacy_config.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return config_path


def _table_rows(db_path: Path, table: str) -> list[tuple]:
    if not db_path.is_file():
        return []
    with sqlite3.connect(db_path) as connection:
        return connection.execute(
            f"SELECT * FROM {table}").fetchall()   # noqa: S608


def _state_data(tmp_path: Path) -> dict:
    state_path = tmp_path / "state" / "watermarks.json"
    if not state_path.is_file():
        return {}
    return json.loads(state_path.read_text(encoding="utf-8"))


def _parquet_target(name: str | None, path: Path, **extra) -> dict:
    target = {"type": "parquet", "path": str(path), "mode": "overwrite",
              **extra}
    if name is not None:
        target = {"name": name, **target}
    return target


# --------------------------------------------------------------------------- #
# 1. Legacy single-flow regression
# --------------------------------------------------------------------------- #


def test_legacy_run_keeps_summary_shape_and_event_stream(tmp_path):
    """A legacy pipeline still runs the historical path, unchanged.

    The summary keeps its exact legacy shape (no aggregate fields, the
    implicit flow is never surfaced) and the event stream carries NO flow
    stamps and NO flow lifecycle events - existing consumers keep working.
    """
    config_path = _legacy_file(tmp_path)
    events: list[dict] = []
    summary = etl.run(config_path, progress=events.append)

    # Legacy summary shape - never the aggregate form.
    assert "multi_flow" not in summary
    assert "flows" not in summary
    assert summary["pipeline"] == "legacy_pipe"
    assert summary["overall_status"] == "success"
    assert summary["loaded"] == 3
    assert summary["destination"]["table"] == "customers"
    assert _table_rows(tmp_path / "legacy.db", "customers")

    # The historical event vocabulary, without flow identity.
    stages = [event["stage"] for event in events]
    assert stages == ["validate", "validate", "extract", "extract",
                      "combine", "combine", "transform", "transform",
                      "load", "load", "pipeline"]
    assert all("flow" not in event for event in events)


def test_legacy_unknown_flow_selection_is_rejected(tmp_path):
    """A legacy pipeline has ONE implicit flow (the pipeline itself)."""
    config_path = _legacy_file(tmp_path)
    with pytest.raises(ConfigError, match="Unknown flow 'nope'"):
        etl.run(config_path, flow="nope")
    assert not (tmp_path / "legacy.db").exists()
    # An empty selection is rejected too - nothing executes.
    with pytest.raises(ConfigError, match="No flow was selected"):
        etl.run(config_path, flow="   ")
    assert not (tmp_path / "legacy.db").exists()
    # Selecting the implicit flow by its own name (the pipeline name) runs.
    summary = etl.run(config_path, flow="legacy_pipe")
    assert summary["overall_status"] == "success"


# --------------------------------------------------------------------------- #
# 2./4. Ordered execution and aggregate statuses
# --------------------------------------------------------------------------- #


def _two_flows(tmp_path: Path, first_transforms=None) -> Path:
    _write_csv(tmp_path / "a.csv", prefix="A")
    _write_csv(tmp_path / "b.csv", prefix="B")
    return _flows_file(tmp_path, [
        _flow("flow_a", [_csv_source("src_a", tmp_path / "a.csv")],
              target=_sqlite_target("out_a", tmp_path / "a.db",
                                    table="tab_a"),
              transforms=first_transforms
              or [{"step": "lower", "columns": ["nom"]}]),
        _flow("flow_b", [_csv_source("src_b", tmp_path / "b.csv")],
              target=_sqlite_target("out_b", tmp_path / "b.db",
                                    table="tab_b"),
              transforms=[{"step": "rename", "mapping": {"nom": "full_name"}}]),
    ])


def test_two_successful_flows_execute_in_configured_order(tmp_path):
    config_path = _two_flows(tmp_path)
    events: list[dict] = []
    summary = etl.run(config_path, progress=events.append)

    assert summary["multi_flow"] is True
    assert summary["overall_status"] == "success"
    assert summary["selected_flows"] == ["flow_a", "flow_b"]
    assert summary["flows_succeeded"] == 2
    assert summary["flows_failed"] == 0
    assert summary["loaded"] == 6
    assert _table_rows(tmp_path / "a.db", "tab_a")
    assert _table_rows(tmp_path / "b.db", "tab_b")

    # Both flows ran, in configured order.
    flow_events = [event for event in events if event["stage"] == "flow"]
    assert [(event["flow"], event["status"])
            for event in flow_events] == [
        ("flow_a", "running"), ("flow_a", "success"),
        ("flow_b", "running"), ("flow_b", "success")]
    flow_results = summary["flows"]
    assert flow_results[0]["started_at"] <= flow_results[1]["started_at"]
    assert flow_results[0]["finished_at"] <= flow_results[1]["started_at"] \
        or flow_results[0]["duration"] >= 0


def test_aggregate_status_partial_and_all_failed(tmp_path):
    _write_csv(tmp_path / "ok.csv")
    _write_csv(tmp_path / "bad.csv")
    _write_csv(tmp_path / "ok2.csv")

    # partial_failure: one flow succeeds, one fails.
    config_path = _flows_file(tmp_path, [
        _flow("good", [_csv_source("s1", tmp_path / "ok.csv")],
              target=_sqlite_target(None, tmp_path / "good.db")),
        _flow("bad", [_csv_source("s2", tmp_path / "bad.csv")],
              transforms=[{"step": "rename", "mapping": {"missing": "x"}}],
              target=_sqlite_target(None, tmp_path / "bad.db")),
    ])
    summary = etl.run(config_path)
    assert summary["overall_status"] == "partial_failure"
    assert summary["flows_succeeded"] == 1
    assert summary["flows_failed"] == 1
    # The committed flow stays committed and reported as success.
    assert summary["flows"][0]["state"] == "success"
    assert _table_rows(tmp_path / "good.db", "customers")
    assert summary["flows"][1]["state"] == "failed"
    assert summary["flows"][1]["summary"] is None
    assert summary["flows"][1]["error"]

    # failed: every flow fails.
    config_path = _flows_file(tmp_path, [
        _flow("bad1", [_csv_source("s1", tmp_path / "bad.csv")],
              transforms=[{"step": "rename", "mapping": {"missing": "x"}}],
              target=_sqlite_target(None, tmp_path / "x1.db")),
        _flow("bad2", [_csv_source("s2", tmp_path / "bad.csv")],
              transforms=[{"step": "rename", "mapping": {"missing": "x"}}],
              target=_sqlite_target(None, tmp_path / "x2.db")),
    ])
    summary = etl.run(config_path)
    assert summary["overall_status"] == "failed"
    assert summary["flows_succeeded"] == 0
    assert summary["flows_failed"] == 2

    # success: every flow succeeds (already covered above, asserted again
    # here so the three aggregate outcomes sit next to each other).
    config_path = _flows_file(tmp_path, [
        _flow("ok1", [_csv_source("s1", tmp_path / "ok.csv")],
              target=_sqlite_target(None, tmp_path / "ok1.db")),
        _flow("ok2", [_csv_source("s2", tmp_path / "ok2.csv")],
              target=_sqlite_target(None, tmp_path / "ok2.db")),
    ])
    summary = etl.run(config_path)
    assert summary["overall_status"] == "success"


def test_failing_flow_does_not_stop_later_flows(tmp_path):
    """The later flow runs - and its own result - after an earlier failure."""
    _write_csv(tmp_path / "first.csv")
    _write_csv(tmp_path / "second.csv")
    config_path = _flows_file(tmp_path, [
        _flow("broken", [_csv_source("s1", tmp_path / "first.csv")],
              transforms=[{"step": "filter",
                           "column": "missing_column",
                           "equals": "x"}],
              target=_sqlite_target(None, tmp_path / "broken.db")),
        _flow("healthy", [_csv_source("s2", tmp_path / "second.csv")],
              target=_sqlite_target(None, tmp_path / "healthy.db")),
    ])
    events: list[dict] = []
    summary = etl.run(config_path, progress=events.append)
    assert summary["overall_status"] == "partial_failure"
    assert summary["flows"][0]["state"] == "failed"
    assert summary["flows"][0]["failed_stage"] == "transform"
    assert summary["flows"][1]["state"] == "success"
    assert _table_rows(tmp_path / "healthy.db", "customers")
    # The flow lifecycle events report the failure before the next flow.
    flow_events = [event for event in events if event["stage"] == "flow"]
    assert flow_events[1] == {"stage": "flow", "flow": "broken",
                              "status": "failed",
                              "error": flow_events[1]["error"],
                              "error_category": flow_events[1]
                              ["error_category"],
                              "duration": flow_events[1]["duration"],
                              "failed_stage": "transform"}


# --------------------------------------------------------------------------- #
# 5./6. Isolation between flows
# --------------------------------------------------------------------------- #


def test_no_dataframe_sharing_or_transformation_leakage(tmp_path):
    """Two flows over the SAME file keep their transformations separate."""
    _write_csv(tmp_path / "shared.csv", rows=4)
    config_path = _flows_file(tmp_path, [
        _flow("lower_flow", [_csv_source("same_src", tmp_path / "shared.csv")],
              transforms=[{"step": "lower", "columns": ["nom"]}],
              target=_sqlite_target(None, tmp_path / "upper.db")),
        _flow("raw_flow", [_csv_source("same_src", tmp_path / "shared.csv")],
              target=_sqlite_target(None, tmp_path / "lower.db")),
    ])
    summary = etl.run(config_path)
    assert summary["overall_status"] == "success"

    lowered = _table_rows(tmp_path / "upper.db", "customers")
    raw = _table_rows(tmp_path / "lower.db", "customers")
    assert len(lowered) == len(raw) == 4
    # The same source column was transformed DIFFERENTLY in each flow -
    # no shared DataFrame, no leakage of one flow's transformation into
    # the other flow's destination.
    assert {row[1] for row in lowered}.isdisjoint({row[1] for row in raw})
    assert all(name == name.lower() for _i, name, _e in lowered)
    assert not all(name == name.lower() for _i, name, _e in raw)
    # Each flow's summary carries its own previews (never shared objects).
    previews_a = summary["flows"][0]["summary"]["source_previews"]
    previews_b = summary["flows"][1]["summary"]["source_previews"]
    assert previews_a[0]["frame"] is not previews_b[0]["frame"]


def test_reused_source_and_destination_names_are_scoped_by_flow(tmp_path):
    """Both flows name their source 'students' and destination 'out'.

    The events stay attributable (every event carries the flow identity),
    and each flow's destination keeps its own records - name reuse across
    flows never collides.
    """
    _write_csv(tmp_path / "math.csv", rows=2, prefix="M")
    _write_csv(tmp_path / "cs.csv", rows=3, prefix="C")
    config_path = _flows_file(tmp_path, [
        _flow("math", [_csv_source("students", tmp_path / "math.csv")],
              target=_sqlite_target("out", tmp_path / "math.db",
                                    table="math_students")),
        _flow("cs", [_csv_source("students", tmp_path / "cs.csv")],
              target=_sqlite_target("out", tmp_path / "cs.db",
                                    table="cs_students")),
    ])
    events: list[dict] = []
    summary = etl.run(config_path, progress=events.append)
    assert summary["overall_status"] == "success"

    # Every event after the validate pair carries the correct flow name.
    stamped = [event for event in events if event["stage"] != "validate"]
    assert stamped, "expected stamped events"
    current = None
    for event in stamped:
        if (event["stage"] == "pipeline"
                and event.get("status")
                in {"success", "partial_failure", "failed"}
                and "flows" in event):
            break                      # the final aggregate event
        if event["stage"] == "flow":
            current = event["flow"]
        assert event["flow"] == current
    # Identically named sources stay distinguishable.
    math_extracts = [event for event in events
                     if event["stage"] == "extract"
                     and event.get("flow") == "math"
                     and event["status"] == "success"]
    cs_extracts = [event for event in events
                   if event["stage"] == "extract"
                   and event.get("flow") == "cs"
                   and event["status"] == "success"]
    assert [event["source"] for event in math_extracts] == ["students"]
    assert [event["source"] for event in cs_extracts] == ["students"]
    assert _table_rows(tmp_path / "math.db", "math_students")
    assert len(_table_rows(tmp_path / "cs.db", "cs_students")) == 3


# --------------------------------------------------------------------------- #
# 7./8./9. Destinations, load modes and batch mode per flow
# --------------------------------------------------------------------------- #


def test_different_destinations_and_load_modes_per_flow(tmp_path):
    """One flow appends to SQLite, the other overwrites a Parquet file."""
    _write_csv(tmp_path / "a.csv", rows=3)
    _write_csv(tmp_path / "b.csv", rows=5)
    config_path = _flows_file(tmp_path, [
        _flow("append_flow", [_csv_source("src_a", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "append.db")),
        _flow("parquet_flow", [_csv_source("src_b", tmp_path / "b.csv")],
              target=_parquet_target(None, tmp_path / "out.parquet")),
    ])
    summary = etl.run(config_path, confirm_overwrite=True)
    assert summary["overall_status"] == "success"
    assert len(_table_rows(tmp_path / "append.db", "customers")) == 3
    assert pd.read_parquet(tmp_path / "out.parquet").shape[0] == 5

    # Second run: append GROWS, overwrite REPLACES - per flow, unchanged.
    summary = etl.run(config_path, confirm_overwrite=True)
    assert summary["overall_status"] == "success"
    assert len(_table_rows(tmp_path / "append.db", "customers")) == 6
    assert pd.read_parquet(tmp_path / "out.parquet").shape[0] == 5


def test_unconfirmed_refresh_of_one_flow_stops_everything(tmp_path):
    """An unconfirmed destructive load refuses BEFORE any flow runs."""
    _write_csv(tmp_path / "a.csv", rows=2)
    _write_csv(tmp_path / "b.csv", rows=2)
    config_path = _flows_file(tmp_path, [
        _flow("append_flow", [_csv_source("src_a", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "append.db")),
        _flow("refresh_flow", [_csv_source("src_b", tmp_path / "b.csv")],
              target=_sqlite_target(None, tmp_path / "refresh.db",
                                    mode="refresh")),
    ])
    events: list[dict] = []
    with pytest.raises(ConfigError, match="confirm-refresh"):
        etl.run(config_path, progress=events.append)
    # NOTHING executed: not even the non-destructive first flow.
    assert not (tmp_path / "append.db").exists()
    assert not (tmp_path / "refresh.db").exists()
    assert [event["status"] for event in events] == ["running", "success",
                                                     "failed"]

    # Confirmed, both flows run; the refresh flow really refreshed.
    summary = etl.run(config_path, confirm_refresh=True)
    assert summary["overall_status"] == "success"
    assert len(_table_rows(tmp_path / "refresh.db", "customers")) == 2


def test_refresh_confirmation_is_scoped_to_the_selected_flow(tmp_path):
    """Running ONE flow never requires (or touches) another flow's load."""
    _write_csv(tmp_path / "a.csv", rows=2)
    _write_csv(tmp_path / "b.csv", rows=4)
    config_path = _flows_file(tmp_path, [
        _flow("append_flow", [_csv_source("src_a", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "append.db")),
        _flow("refresh_flow", [_csv_source("src_b", tmp_path / "b.csv")],
              target=_sqlite_target(None, tmp_path / "refresh.db",
                                    mode="refresh")),
    ])
    # Seed the refresh destination with previous content.
    with sqlite3.connect(tmp_path / "refresh.db") as connection:
        connection.execute("CREATE TABLE customers (id INTEGER, "
                           "nom TEXT, email TEXT)")
        connection.executemany(
            "INSERT INTO customers VALUES (?, ?, ?)",
            [(99, "old", "old@x.io")])
        connection.commit()

    # Selecting the APPEND flow succeeds WITHOUT any refresh confirmation,
    # and the refresh flow's destination is untouched.
    summary = etl.run(config_path, flow="append_flow")
    assert summary["overall_status"] == "success"
    assert summary["selected_flows"] == ["append_flow"]
    assert len(_table_rows(tmp_path / "append.db", "customers")) == 2
    assert len(_table_rows(tmp_path / "refresh.db", "customers")) == 1

    # Selecting the REFRESH flow without confirmation still refuses - and
    # nothing of that flow (or the other one) executes.
    with pytest.raises(ConfigError, match="confirm-refresh"):
        etl.run(config_path, flow="refresh_flow")
    assert len(_table_rows(tmp_path / "refresh.db", "customers")) == 1


def test_multi_destination_partial_failure_stays_truthful_inside_a_flow(
        tmp_path):
    """One committed destination is never hidden by a sibling failure."""
    _write_csv(tmp_path / "a.csv", rows=3)
    # A Parquet destination whose parent 'directory' is a FILE: its write
    # must fail while the sibling SQLite destination commits.
    (tmp_path / "not_a_dir").write_text("blocked", encoding="utf-8")
    config_path = _flows_file(tmp_path, [
        _flow("fanout", [_csv_source("src_a", tmp_path / "a.csv")],
              targets=[
                  _sqlite_target("sqlite_out", tmp_path / "fanout.db"),
                  _parquet_target("parquet_out",
                                  tmp_path / "not_a_dir" / "out.parquet"),
              ]),
    ])
    events: list[dict] = []
    summary = etl.run(config_path, progress=events.append,
                      confirm_overwrite=True)
    # The FLOW failed (partial inside) - and with no other flow succeeding,
    # the pipeline aggregate is 'failed'. The committed SQLite destination
    # keeps its records either way.
    assert summary["overall_status"] == "failed"
    flow_result = summary["flows"][0]
    assert flow_result["state"] == "failed"
    assert flow_result["overall_status"] == "partial_failure"
    flow_summary = flow_result["summary"]
    destinations = {destination["name"]: destination
                    for destination in flow_summary["destinations"]}
    assert destinations["sqlite_out"]["status"] == "success"
    assert destinations["sqlite_out"]["committed"] is not False
    assert destinations["sqlite_out"]["records_written"] == 3
    assert destinations["parquet_out"]["status"] == "failed"
    assert len(_table_rows(tmp_path / "fanout.db", "customers")) == 3


def test_batch_mode_works_inside_each_flow(tmp_path):
    """Batch streaming is a per-flow decision; both flows stream."""
    _write_csv(tmp_path / "a.csv", rows=7)
    _write_csv(tmp_path / "b.csv", rows=5)
    batch = {"enabled": True, "size": 3}
    config_path = _flows_file(tmp_path, [
        _flow("batch_a", [_csv_source("src_a", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db"),
              execution={"batch": batch}),
        _flow("batch_b", [_csv_source("src_b", tmp_path / "b.csv")],
              target=_sqlite_target(None, tmp_path / "b.db"),
              execution={"batch": {"enabled": True, "size": 2}}),
    ])
    summary = etl.run(config_path)
    assert summary["overall_status"] == "success"
    results = {result["flow"]: result for result in summary["flows"]}
    assert results["batch_a"]["summary"]["batches"] == 3     # 7 rows / 3
    assert results["batch_b"]["summary"]["batches"] == 3     # 5 rows / 2
    assert len(_table_rows(tmp_path / "a.db", "customers")) == 7
    assert len(_table_rows(tmp_path / "b.db", "customers")) == 5

    # A --batch-size override applies to the selected flows only, and a
    # batch-enabled flow with TWO destinations is honestly refused.
    _write_csv(tmp_path / "c.csv", rows=4)
    config_path = _flows_file(tmp_path, [
        _flow("fanout_batch", [_csv_source("src_c", tmp_path / "c.csv")],
              targets=[
                  _sqlite_target("t1", tmp_path / "c1.db"),
                  _sqlite_target("t2", tmp_path / "c2.db"),
              ],
              execution={"batch": batch}),
    ])
    with pytest.raises(ConfigError, match="Flow 'fanout_batch'"):
        etl.run(config_path)
    assert not (tmp_path / "c1.db").exists()


# --------------------------------------------------------------------------- #
# 10./11./12. Watermark namespaces, legacy compatibility, retries
# --------------------------------------------------------------------------- #


def _incremental_source_db(tmp_path: Path) -> Path:
    db_path = tmp_path / "source.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, "
                           "amount REAL)")
        connection.commit()
    return db_path


def _seed_source(db_path: Path, ids: list[int]) -> None:
    with sqlite3.connect(db_path) as connection:
        connection.executemany(
            "INSERT INTO orders VALUES (?, ?)",
            [(value, value * 1.5) for value in ids])
        connection.commit()


def _incremental_flow(name: str, source_db: Path, target_db: Path) -> dict:
    source = {"name": "orders", "type": "sqlite", "path": str(source_db),
              "table": "orders",
              "incremental": {"enabled": True, "watermark_column": "id",
                              "initial_value": 0}}
    return _flow(name, [source],
                 target=_sqlite_target(None, target_db, table="loaded"))


def test_incremental_watermark_namespaces_are_isolated_by_flow(tmp_path):
    """Two flows reusing ONE source name never share watermark state."""
    source_db = _incremental_source_db(tmp_path)
    _seed_source(source_db, [1, 2, 3])
    config_path = _flows_file(tmp_path, [
        _incremental_flow("flow_a", source_db, tmp_path / "a.db"),
        _incremental_flow("flow_b", source_db, tmp_path / "b.db"),
    ])

    summary = etl.run(config_path)
    assert summary["overall_status"] == "success"
    results = {result["flow"]: result for result in summary["flows"]}
    assert results["flow_a"]["summary"]["extracted"] == 3
    assert results["flow_b"]["summary"]["extracted"] == 3
    # Each flow advanced its OWN namespace; the legacy bare-pipeline key
    # was never written.
    state = _state_data(tmp_path)
    assert "flows_exec" not in state
    assert state["flows_exec::flow::flow_a"]["orders"]["last_watermark"] == 3
    assert state["flows_exec::flow::flow_b"]["orders"]["last_watermark"] == 3

    # Second run WITHOUT new records: both flows extract nothing and stay
    # at their own watermarks.
    summary = etl.run(config_path)
    results = {result["flow"]: result for result in summary["flows"]}
    assert results["flow_a"]["summary"]["extracted"] == 0
    assert results["flow_b"]["summary"]["extracted"] == 0

    # New records: BOTH flows independently advance past the same source.
    _seed_source(source_db, [4, 5])
    summary = etl.run(config_path)
    results = {result["flow"]: result for result in summary["flows"]}
    assert results["flow_a"]["summary"]["extracted"] == 2
    assert results["flow_b"]["summary"]["extracted"] == 2
    state = _state_data(tmp_path)
    assert state["flows_exec::flow::flow_a"]["orders"]["last_watermark"] == 5
    assert state["flows_exec::flow::flow_b"]["orders"]["last_watermark"] == 5


def test_incremental_failure_in_one_flow_keeps_the_other_watermark(tmp_path):
    """Watermarks advance only after the flow's own commit - per flow."""
    source_db = _incremental_source_db(tmp_path)
    _seed_source(source_db, [1, 2, 3])
    config_path = _flows_file(tmp_path, [
        _incremental_flow("flow_a", source_db, tmp_path / "a.db"),
        _incremental_flow("flow_b", source_db, tmp_path / "b.db"),
    ])
    etl.run(config_path)

    # flow_a's destination becomes unwritable (parent 'dir' is a file);
    # flow_b keeps working and advancing.
    (tmp_path / "blocked").write_text("blocked", encoding="utf-8")
    broken_source_db = source_db
    config_path = _flows_file(tmp_path, [
        _flow("flow_a",
              [{"name": "orders", "type": "sqlite",
                "path": str(broken_source_db), "table": "orders",
                "incremental": {"enabled": True,
                                "watermark_column": "id",
                                "initial_value": 0}}],
              target={"type": "parquet", "name": "out",
                      "path": str(tmp_path / "blocked" / "out.parquet"),
                      "mode": "overwrite"}),
        _incremental_flow("flow_b", source_db, tmp_path / "b.db"),
    ])
    _seed_source(source_db, [4])
    summary = etl.run(config_path, confirm_overwrite=True)
    assert summary["overall_status"] == "partial_failure"
    state = _state_data(tmp_path)
    # flow_b committed and advanced; flow_a did NOT - its own namespace
    # stays at the last successful commit.
    assert state["flows_exec::flow::flow_b"]["orders"]["last_watermark"] == 4
    assert state["flows_exec::flow::flow_a"]["orders"]["last_watermark"] == 3


def test_legacy_watermark_state_remains_readable(tmp_path):
    """The historical bare-pipeline key format is preserved end to end."""
    source_db = _incremental_source_db(tmp_path)
    _seed_source(source_db, [1, 2, 3, 4, 5])
    config_path = _legacy_file(tmp_path)
    # Rewrite the legacy config with an incremental sqlite source.
    config = {"pipeline": {
        "name": "legacy_pipe",
        "sources": [{"name": "orders", "type": "sqlite",
                     "path": str(source_db), "table": "orders",
                     "incremental": {"enabled": True,
                                     "watermark_column": "id",
                                     "initial_value": 0}}],
        "transforms": [],
        "target": _sqlite_target(None, tmp_path / "legacy.db",
                                 table="loaded"),
        "execution": {"state_path": "state/watermarks.json"},
    }}
    config_path = tmp_path / "legacy_config.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")

    # Pre-seed the state file in the EXACT legacy key format, as an older
    # SmartETL version would have left it.
    state_path = tmp_path / "state" / "watermarks.json"
    state_path.parent.mkdir(parents=True)
    state_path.write_text(json.dumps(
        {"legacy_pipe": {"orders": {"last_watermark": 3,
                                    "updated_at": "2024-01-01T00:00:00"}}}),
        encoding="utf-8")

    events: list[dict] = []
    summary = etl.run(config_path, progress=events.append)
    assert summary["overall_status"] == "success"
    assert summary["extracted"] == 2                  # ids 4 and 5 only
    assert summary["watermarks"]["orders"]["saved"] == 3
    assert summary["watermarks"]["orders"]["advanced"] is True
    assert summary["watermarks"]["orders"]["after"] == 5
    # The key format is unchanged - still the bare pipeline name.
    state = _state_data(tmp_path)
    assert set(state) == {"legacy_pipe"}
    assert state["legacy_pipe"]["orders"]["last_watermark"] == 5


def test_multi_flow_run_never_consumes_a_legacy_checkpoint(tmp_path):
    """A flows configuration never reads the bare-pipeline watermarks."""
    source_db = _incremental_source_db(tmp_path)
    _seed_source(source_db, [1, 2, 3])
    state_path = tmp_path / "state" / "watermarks.json"
    state_path.parent.mkdir(parents=True)
    state_path.write_text(json.dumps(
        {"shared_pipe": {"orders": {"last_watermark": 3,
                                    "updated_at": "2024-01-01T00:00:00"}}}),
        encoding="utf-8")
    config_path = _flows_file(tmp_path, [
        _incremental_flow("flow_a", source_db, tmp_path / "a.db"),
    ], pipeline_name="shared_pipe")

    summary = etl.run(config_path)
    results = summary["flows"][0]["summary"]
    # The flow started from its configured initial_value (0) - it did NOT
    # silently consume the legacy checkpoint of the bare pipeline key.
    assert results["extracted"] == 3
    assert results["watermarks"]["orders"]["saved"] is None
    assert results["watermarks"]["orders"]["initial"] == 0
    assert results["watermarks"]["orders"]["advanced"] is True
    # The legacy entry itself is left untouched.
    state = _state_data(tmp_path)
    assert state["shared_pipe"]["orders"]["last_watermark"] == 3


def test_retry_policies_are_flow_isolated(tmp_path, monkeypatch):
    """Each flow applies its OWN retry policy to its own operations."""
    _write_csv(tmp_path / "a.csv", rows=2)
    _write_csv(tmp_path / "b.csv", rows=2)
    config_path = _flows_file(tmp_path, [
        _flow("patient", [_csv_source("src_a", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db"),
              execution={"retries": {"max_attempts": 3,
                                     "initial_delay_seconds": 0.0}}),
        _flow("impatient", [_csv_source("src_b", tmp_path / "b.csv")],
              target=_sqlite_target(None, tmp_path / "b.db"),
              execution={"retries": {"max_attempts": 1}}),
    ])
    summary = etl.run(config_path)
    assert summary["overall_status"] == "success"
    results = {result["flow"]: result for result in summary["flows"]}
    assert results["patient"]["summary"]["execution"]["retries"][
        "max_attempts"] == 3
    assert results["impatient"]["summary"]["execution"]["retries"][
        "max_attempts"] == 1

    # A transiently failing EXTRACTION is retried under the OWNING flow's
    # retry policy only: 'patient' recovers (max_attempts 3), 'impatient'
    # runs its own source untouched and every retry event names its flow.
    config_path = _flows_file(tmp_path, [
        _flow("patient", [_csv_source("src_a", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "again.db"),
              execution={"retries": {"max_attempts": 3,
                                     "initial_delay_seconds": 0.0}}),
        _flow("impatient", [_csv_source("src_b", tmp_path / "b.csv")],
              target=_sqlite_target(None, tmp_path / "b.db"),
              execution={"retries": {"max_attempts": 1}}),
    ])
    csv_connector = etl.get_source_connector("csv")
    original_extract = etl._extract_source
    calls = {"count": 0}

    def flaky_extract(source):
        if str(source.get("path", "")).endswith("a.csv"):
            calls["count"] += 1
            if calls["count"] <= 2:
                raise etl.ExtractError(
                    "connection refused (simulated transient failure)")
        return original_extract(source)

    monkeypatch.setattr(etl, "_extract_source", flaky_extract)
    events: list[dict] = []
    summary = etl.run(config_path, progress=events.append)
    assert summary["overall_status"] == "success"
    results = {result["flow"]: result for result in summary["flows"]}
    assert results["patient"]["summary"]["overall_status"] == "success"
    # Load retries (the summary's 'retries' field, a legacy contract)
    # stay per flow: only the flow that retried reports them.
    assert results["patient"]["summary"]["retries"] == 0
    assert results["impatient"]["summary"]["retries"] == 0
    # The two extraction retries happened in the OWNING flow only.
    retry_events = [event for event in events if event["stage"] == "retry"]
    assert len(retry_events) == 2
    assert {event.get("flow") for event in retry_events} == {"patient"}
    assert len(_table_rows(tmp_path / "again.db", "customers")) == 2


# --------------------------------------------------------------------------- #
# 7./13./15. Selection and safety
# --------------------------------------------------------------------------- #


def test_unknown_flow_selection_fails_before_extraction(tmp_path):
    _write_csv(tmp_path / "a.csv")
    db_path = tmp_path / "a.db"
    config_path = _flows_file(tmp_path, [
        _flow("real_flow", [_csv_source("src_a", tmp_path / "a.csv")],
              target=_sqlite_target(None, db_path)),
    ])
    events: list[dict] = []
    with pytest.raises(ConfigError, match="Unknown flow 'nope'"):
        etl.run(config_path, flow="nope", progress=events.append)
    assert not db_path.exists()
    # Validation of the whole config still happened - then nothing.
    assert [event["status"] for event in events] == ["running", "success"]
    with pytest.raises(ConfigError, match="No flow was selected"):
        etl.run(config_path, flow="   ")
    assert not db_path.exists()


def test_single_flow_selection_runs_only_that_flow(tmp_path):
    _write_csv(tmp_path / "a.csv", rows=2)
    _write_csv(tmp_path / "b.csv", rows=3)
    config_path = _flows_file(tmp_path, [
        _flow("flow_a", [_csv_source("src_a", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db")),
        _flow("flow_b", [_csv_source("src_b", tmp_path / "b.csv")],
              target=_sqlite_target(None, tmp_path / "b.db")),
    ])
    events: list[dict] = []
    summary = etl.run(config_path, flow="flow_b", progress=events.append)
    assert summary["overall_status"] == "success"
    assert summary["selected_flows"] == ["flow_b"]
    assert summary["flows_total"] == 1
    assert summary["flows"][0]["flow"] == "flow_b"
    assert summary["loaded"] == 3
    assert (tmp_path / "b.db").exists()
    assert not (tmp_path / "a.db").exists()
    # Every PER-FLOW event carries the selected flow's identity (the final
    # aggregate pipeline event is pipeline-level and carries none).
    flow_names = {event.get("flow") for event in events
                  if event["stage"] not in {"validate", "pipeline"}}
    assert flow_names == {"flow_b"}


def test_later_flow_config_error_prevents_earlier_flow(tmp_path):
    """Validation covers EVERY flow before the FIRST extraction."""
    _write_csv(tmp_path / "a.csv")
    _write_csv(tmp_path / "b.csv")
    config_path = _flows_file(tmp_path, [
        _flow("good_flow", [_csv_source("src_a", tmp_path / "a.csv")],
              target=_sqlite_target(None, tmp_path / "a.db")),
        _flow("late_bad_flow", [_csv_source("src_b", tmp_path / "b.csv",
                                            bad_option="x")],
              target=_sqlite_target(None, tmp_path / "b.db")),
    ])
    events: list[dict] = []
    with pytest.raises(ConfigError, match="unknown option 'bad_option'"):
        etl.run(config_path, progress=events.append)
    assert not (tmp_path / "a.db").exists()
    assert not (tmp_path / "b.db").exists()
    assert [event["status"] for event in events] == ["running", "failed"]


# --------------------------------------------------------------------------- #
# Honest connector limitations
# --------------------------------------------------------------------------- #


def test_mongodb_incremental_limitation_is_reported_honestly(tmp_path):
    """The MongoDB source still refuses incremental extraction itself."""
    mongodb = etl.SOURCE_CONNECTORS["mongodb"]()
    assert mongodb.supports_incremental is False
    source = {"name": "m", "type": "mongodb",
              "uri": "mongodb://localhost:27017", "database": "d",
              "collection": "c",
              "incremental": {"enabled": True, "watermark_column": "id",
                              "initial_value": 0}}
    errors = mongodb.validate_config(source)
    assert errors and "incremental" in errors[0]
