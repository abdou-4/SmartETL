"""Phase 3.3 tests: the Parquet destination connector.

The tests run the REAL connector against files in tmp_path: new output,
overwrite, atomic-write failure protection, data type preservation and
metadata/preview. Parquet has no transactions - the tests also verify the
connector is honest about that (overwrite only, explicit confirmation).
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from connectors import get_destination_connector  # noqa: E402
from connectors.base import LoadError  # noqa: E402

FRAME = pd.DataFrame({
    "id": pd.Series([1, 2, 3], dtype="int64"),
    "nom": pd.Series(["Ali", "Sarah", "Marc"], dtype="object"),
    "score": pd.Series([1.5, 2.5, 3.5], dtype="float64"),
    "active": pd.Series([True, False, True], dtype="bool"),
    "when": pd.to_datetime(["2026-01-01", "2026-01-02", "2026-01-03"]),
})


@pytest.fixture
def connector():
    return get_destination_connector("parquet")


def _target(tmp_path, mode="overwrite"):
    return {"type": "parquet", "path": str(tmp_path / "outputs" /
                                            "customers.parquet"),
            "mode": mode}


# --------------------------------------------------------------------------- #
# Declaration, validation, identity
# --------------------------------------------------------------------------- #


def test_parquet_supports_overwrite_only(connector):
    assert connector.supported_load_modes == frozenset({"overwrite"})
    assert connector.default_load_mode == "overwrite"
    errors = connector.validate_config({"path": "out/customers.parquet",
                                        "mode": "append"})
    assert any("overwrite only" in error for error in errors)
    errors = connector.validate_config({"path": "out/customers.csv"})
    assert any("extension" in error for error in errors)
    assert connector.validate_config({"path": "out/customers.parquet"}) == []


def test_describe_target_is_a_file(connector, tmp_path):
    identity = connector.describe_target(_target(tmp_path))
    assert identity["kind"] == "file"
    assert identity["table"] is None and identity["schema"] is None
    assert identity["file"].endswith("customers.parquet")


# --------------------------------------------------------------------------- #
# Writing: new output, overwrite, atomic protection
# --------------------------------------------------------------------------- #


def test_new_output_is_written_and_inspected(connector, tmp_path):
    normalized = connector.normalize_config(_target(tmp_path), base_dir=tmp_path)
    result = connector.load(FRAME, normalized, "overwrite")
    assert result.records_written == 3
    assert result.load_mode == "overwrite"
    assert result.details["size_bytes"] > 0
    assert (tmp_path / "outputs" / "customers.parquet").is_file()

    inspection = connector.inspect_destination(normalized)
    assert inspection["available"] is True
    assert inspection["rows"] == 3
    assert inspection["num_row_groups"] >= 1
    assert "id" in inspection["schema"]
    assert inspection["size_bytes"] == result.details["size_bytes"]


def test_overwrite_replaces_the_previous_content(connector, tmp_path):
    normalized = connector.normalize_config(_target(tmp_path), base_dir=tmp_path)
    connector.load(FRAME, normalized, "overwrite")
    connector.load(FRAME.head(1), normalized, "overwrite")
    inspection = connector.inspect_destination(normalized)
    assert inspection["rows"] == 1


def test_failed_write_keeps_the_previous_file_and_leaves_no_temporaries(
        connector, tmp_path, monkeypatch):
    """The atomic write contract: a failed write must not touch the old file."""
    normalized = connector.normalize_config(_target(tmp_path), base_dir=tmp_path)
    connector.load(FRAME, normalized, "overwrite")
    good_bytes = (tmp_path / "outputs" / "customers.parquet").read_bytes()

    def failing_to_parquet(self, *args, **kwargs):
        raise OSError("simulated disk failure")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", failing_to_parquet)
    with pytest.raises(LoadError, match="previous"):
        connector.load(FRAME.head(1), normalized, "overwrite")
    monkeypatch.undo()

    # The previous output is intact and no temporary file is left behind.
    assert (tmp_path / "outputs" / "customers.parquet").read_bytes() == \
        good_bytes
    leftovers = [path.name for path in (tmp_path / "outputs").iterdir()
                 if path.name.startswith(".")]
    assert leftovers == []


def test_data_types_are_preserved(connector, tmp_path):
    normalized = connector.normalize_config(_target(tmp_path), base_dir=tmp_path)
    connector.load(FRAME, normalized, "overwrite")
    read_back = connector.preview_destination(normalized, limit=10)
    assert read_back["id"].dtype == FRAME["id"].dtype
    assert read_back["score"].dtype == FRAME["score"].dtype
    assert read_back["active"].dtype == FRAME["active"].dtype
    assert read_back["when"].dtype == FRAME["when"].dtype
    assert read_back["nom"].tolist() == FRAME["nom"].tolist()


def test_preview_is_limited_and_reads_only_that_many_rows(connector, tmp_path):
    normalized = connector.normalize_config(_target(tmp_path), base_dir=tmp_path)
    connector.load(FRAME, normalized, "overwrite")
    preview = connector.preview_destination(normalized, limit=2)
    assert len(preview) == 2
    assert preview["id"].tolist() == [1, 2]


def test_preview_of_a_missing_file_returns_none(connector, tmp_path):
    normalized = connector.normalize_config(_target(tmp_path), base_dir=tmp_path)
    assert connector.preview_destination(normalized) is None


# --------------------------------------------------------------------------- #
# Confirmation policy + engine integration
# --------------------------------------------------------------------------- #


def _pipeline_config(tmp_path) -> str:
    """A minimal CSV -> Parquet pipeline for run()-level tests."""
    clients = tmp_path / "clients.csv"
    clients.write_text("id;nom\n1;Ali\n2;Sarah\n3;Marc\n", encoding="utf-8")
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "pipeline:\n"
        "  name: parquet_probe\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ';'\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: parquet\n"
        "    path: outputs/customers.parquet\n"
        "    mode: overwrite\n",
        encoding="utf-8")
    return str(config_path)


def test_unconfirmed_overwrite_is_refused_before_anything_runs(tmp_path):
    config_path = _pipeline_config(tmp_path)
    with pytest.raises(etl.ConfigError, match="confirm-overwrite"):
        etl.run(config_path)
    assert not (tmp_path / "outputs" / "customers.parquet").exists()


def test_confirmed_overwrite_runs_and_reports_the_file_destination(tmp_path):
    config_path = _pipeline_config(tmp_path)
    summary = etl.run(config_path, confirm_overwrite=True)
    assert summary["loaded"] == 3
    destination = summary["destination"]
    assert destination["type"] == "parquet"
    assert destination["kind"] == "file"
    assert destination["file"].endswith("customers.parquet")
    assert destination["records_written"] == 3
    assert destination["records_removed"] is None
    assert summary["records_removed"] is None
    # The read-back really comes from the written file.
    assert summary["output_preview"]["source"] == "parquet"
    assert summary["output_preview"]["frame"]["id"].tolist() == [1, 2, 3]
    assert (tmp_path / "outputs" / "customers.parquet").is_file()


def test_second_overwrite_also_needs_a_fresh_confirmation(tmp_path):
    config_path = _pipeline_config(tmp_path)
    etl.run(config_path, confirm_overwrite=True)
    with pytest.raises(etl.ConfigError, match="confirm-overwrite"):
        etl.run(config_path)                    # every overwrite is confirmed
    summary = etl.run(config_path, confirm_overwrite=True)
    assert summary["loaded"] == 3


def test_engine_check_distinguishes_read_back_from_transformed(tmp_path):
    """A Parquet read-back is labeled with the destination, not 'transformed'."""
    config_path = _pipeline_config(tmp_path)
    summary = etl.run(config_path, confirm_overwrite=True)
    assert summary["output_preview"]["label"].startswith("Parquet read-back")
