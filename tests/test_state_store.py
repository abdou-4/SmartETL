"""Phase 3.4 tests: the persistent watermark state store.

The tests run the REAL store against throwaway files in tmp_path: reads,
atomic updates, type round-trips (int / float / str / datetime / date),
corruption handling (never a silent reset) and the guarantee that no
credential ever enters the state file.
"""

from __future__ import annotations

import json
import sys
from datetime import date, datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from state_store import (StateStoreError, WatermarkStore, decode_watermark,
                         encode_watermark)


# --------------------------------------------------------------------------- #
# Reads and updates
# --------------------------------------------------------------------------- #


def test_missing_state_file_reads_as_no_state(tmp_path):
    store = WatermarkStore(tmp_path / "state" / "watermarks.json")
    assert store.read("pipeline", "orders") is None
    assert store.read_entry("pipeline", "orders") is None


def test_update_creates_the_state_file_and_the_directory(tmp_path):
    path = tmp_path / "nested" / "state" / "watermarks.json"
    store = WatermarkStore(path)
    entry = store.update("integration_clients", "orders_mysql", 10500)
    assert entry["last_watermark"] == 10500
    assert path.is_file()
    assert store.read("integration_clients", "orders_mysql") == 10500


def test_state_is_keyed_by_pipeline_and_source(tmp_path):
    store = WatermarkStore(tmp_path / "watermarks.json")
    store.update("pipeline_a", "orders", 10)
    store.update("pipeline_a", "clients", 20)
    store.update("pipeline_b", "orders", 30)
    assert store.read("pipeline_a", "orders") == 10
    assert store.read("pipeline_a", "clients") == 20
    assert store.read("pipeline_b", "orders") == 30
    data = json.loads((tmp_path / "watermarks.json").read_text())
    assert data["pipeline_a"]["orders"]["last_watermark"] == 10


def test_stored_shape_matches_the_documented_example(tmp_path):
    path = tmp_path / "watermarks.json"
    WatermarkStore(path).update("integration_clients", "orders_mysql", 10500)
    data = json.loads(path.read_text())
    entry = data["integration_clients"]["orders_mysql"]
    assert entry["last_watermark"] == 10500
    assert "updated_at" in entry          # ISO timestamp of the update


def test_update_overwrites_the_previous_watermark(tmp_path):
    store = WatermarkStore(tmp_path / "watermarks.json")
    store.update("p", "s", 100)
    store.update("p", "s", 250)
    assert store.read("p", "s") == 250


# --------------------------------------------------------------------------- #
# Watermark value types
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("value", [0, 10500, -3, 1.5, "2026-12-04",
                                   "some-position", True])
def test_scalar_watermarks_round_trip(tmp_path, value):
    store = WatermarkStore(tmp_path / "watermarks.json")
    store.update("p", "s", value)
    assert store.read("p", "s") == value


def test_datetime_and_date_watermarks_round_trip(tmp_path):
    store = WatermarkStore(tmp_path / "watermarks.json")
    stamp = datetime(2026, 12, 4, 12, 30, 45)
    store.update("p", "stamp", stamp)
    store.update("p", "day", date(2026, 12, 4))
    assert store.read("p", "stamp") == stamp
    assert store.read("p", "day") == date(2026, 12, 4)
    # Stored as ISO strings with an explicit type tag (JSON has no dates):
    data = json.loads((tmp_path / "watermarks.json").read_text())
    assert data["p"]["stamp"]["watermark_type"] == "datetime"
    assert data["p"]["stamp"]["last_watermark"] == "2026-12-04T12:30:45"


def test_decode_rejects_malformed_entries():
    with pytest.raises(StateStoreError, match="malformed"):
        decode_watermark({"no_value_key": 1}, "pipeline 'p', source 's'")
    with pytest.raises(StateStoreError, match="never reset"):
        decode_watermark("not-a-dict", "pipeline 'p', source 's'")


def test_decode_rejects_unknown_type_tags():
    with pytest.raises(StateStoreError, match="unknown type tag"):
        decode_watermark({"last_watermark": "x", "watermark_type": "blob"},
                         "p/s")


def test_decode_rejects_unparseable_datetimes():
    with pytest.raises(StateStoreError, match="cannot be parsed"):
        decode_watermark({"last_watermark": "not-a-date",
                          "watermark_type": "datetime"}, "p/s")


# --------------------------------------------------------------------------- #
# Corrupted state files: clear errors, NEVER a silent reset
# --------------------------------------------------------------------------- #


def test_corrupted_json_is_a_clear_error(tmp_path):
    path = tmp_path / "watermarks.json"
    path.write_text("{not json at all", encoding="utf-8")
    store = WatermarkStore(path)
    with pytest.raises(StateStoreError, match="not valid JSON"):
        store.read("p", "s")


def test_non_object_top_level_is_a_clear_error(tmp_path):
    path = tmp_path / "watermarks.json"
    path.write_text("[1, 2, 3]", encoding="utf-8")
    store = WatermarkStore(path)
    with pytest.raises(StateStoreError, match="JSON object at the top level"):
        store.read("p", "s")


def test_update_refuses_to_run_on_a_corrupted_file(tmp_path):
    # A corrupted state is never silently overwritten: the user decides.
    path = tmp_path / "watermarks.json"
    path.write_text("{{{ broken", encoding="utf-8")
    store = WatermarkStore(path)
    with pytest.raises(StateStoreError):
        store.update("p", "s", 1)


def test_empty_state_file_is_treated_as_no_state(tmp_path):
    path = tmp_path / "watermarks.json"
    path.write_text("", encoding="utf-8")
    store = WatermarkStore(path)
    assert store.read("p", "s") is None
    store.update("p", "s", 5)             # and can be written afterwards
    assert store.read("p", "s") == 5


# --------------------------------------------------------------------------- #
# Safety properties
# --------------------------------------------------------------------------- #


def test_no_credentials_are_stored(tmp_path):
    path = tmp_path / "watermarks.json"
    store = WatermarkStore(path)
    store.update("pipeline", "mysql_orders", 42)
    content = path.read_text(encoding="utf-8")
    assert "mysql://" not in content
    assert "postgresql" not in content
    assert "password" not in content
    assert "dsn" not in content.lower()


def test_updates_are_atomic_no_temporary_files_left_behind(tmp_path):
    path = tmp_path / "watermarks.json"
    store = WatermarkStore(path)
    for value in range(1, 6):
        store.update("p", "s", value)
    leftovers = [item for item in tmp_path.iterdir()
                 if item.name != path.name]
    assert leftovers == []               # the .tmp file never survives
    assert store.read("p", "s") == 5


def test_unwritable_directory_is_a_clear_error(tmp_path):
    import os
    if os.geteuid() == 0:                 # root bypasses directory permissions
        pytest.skip("directory permissions do not restrict the root user")
    directory = tmp_path / "blocked"
    directory.mkdir()
    directory.chmod(0o500)               # read-only
    store = WatermarkStore(directory / "watermarks.json")
    with pytest.raises(StateStoreError):
        store.update("p", "s", 1)
    directory.chmod(0o700)               # allow tmp_path cleanup


def test_empty_pipeline_or_source_name_is_rejected(tmp_path):
    store = WatermarkStore(tmp_path / "watermarks.json")
    with pytest.raises(StateStoreError, match="non-empty"):
        store.update("", "s", 1)
    with pytest.raises(StateStoreError, match="non-empty"):
        store.update("p", "  ", 1)
