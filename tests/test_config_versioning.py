"""Phase 3 tests: configuration schema versioning and migration.

Covers the compatibility strategy WITHOUT rewriting any user file:

- existing (legacy, version-less) configurations keep loading and
  validating unchanged - including the project config.yaml, the
  Multi-Flow form and the University DW example;
- version detection (missing key = legacy; malformed key = error);
- explicit migration: non-mutating, chain-registered, predictable errors;
- YAML comments and round-trip behaviour are preserved through migration;
- the engine validator integrates the version checks non-breaking.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from connectors.base import ConfigError  # noqa: E402
from core.configuration.schema import (CONFIG_VERSION_KEY,  # noqa: E402
                                       CURRENT_VERSION, LEGACY_VERSION,
                                       detect_version, known_versions,
                                       migration_path, migrate_document,
                                       register_migration,
                                       registered_migrations,
                                       reset_migrations,
                                       validate_version_key)
from core.configuration.document_io import dump_document, load_document  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]
EXAMPLE_CONFIG = PROJECT_ROOT / "examples" / "university_dw" / \
    "university_dw.yaml"


@pytest.fixture(autouse=True)
def _clean_migration_registry():
    """Keep every test's registered migrations isolated."""
    yield
    reset_migrations()


# --------------------------------------------------------------------------- #
# Existing configurations keep working (legacy compatibility)
# --------------------------------------------------------------------------- #


def test_document_without_version_key_is_legacy():
    document = {"pipeline": {"name": "x"}}
    assert detect_version(document) == LEGACY_VERSION
    # Only the ABSENT key means legacy ...
    assert CONFIG_VERSION_KEY not in document
    # ... and the real regression guard: a missing version key is NEVER a
    # validation error - the legacy compatibility holds on every level.
    assert validate_version_key(document) == []


def test_explicit_null_version_is_a_clear_error(tmp_path):
    """C2: an explicitly supplied ``version: null`` is malformed, not legacy.

    The key WAS supplied - it just carries no version - so silently loading
    it as the legacy format would hide a broken file. A missing key keeps
    the legacy compatibility (see the test above).
    """
    with pytest.raises(ConfigError) as excinfo:
        detect_version({CONFIG_VERSION_KEY: None})
    assert CONFIG_VERSION_KEY in str(excinfo.value)
    assert validate_version_key({CONFIG_VERSION_KEY: None})
    # ... and the PUBLIC configuration/engine validation entry point
    # (etl.validate_config - the same function the CLI and the document
    # service call) rejects the document instead of accepting the file.
    (tmp_path / "in.csv").write_text("id\n1\n", encoding="utf-8")
    config = {
        "version": None,
        "pipeline": {
            "name": "null-version",
            "sources": [{"name": "s", "type": "csv",
                         "path": str(tmp_path / "in.csv")}],
            "target": {"type": "parquet",
                       "path": str(tmp_path / "out.parquet")},
        },
    }
    with pytest.raises(ConfigError) as excinfo:
        etl.validate_config(config, tmp_path / "config.yaml")
    assert "version" in str(excinfo.value)


def test_legacy_document_validates_without_the_version_key(tmp_path):
    config = {
        "pipeline": {
            "name": "legacy",
            "sources": [{"name": "s", "type": "csv",
                         "path": str(tmp_path / "in.csv")}],
            "target": {"type": "parquet",
                       "path": str(tmp_path / "out.parquet")},
        },
    }
    (tmp_path / "in.csv").write_text("id\n1\n", encoding="utf-8")
    normalized = etl.validate_config(config, tmp_path / "config.yaml")
    assert normalized["pipeline"]["name"] == "legacy"
    # The validator never ADDS a version key to the configuration.
    assert CONFIG_VERSION_KEY not in normalized


def test_version_key_explicit_current_version_is_valid(tmp_path):
    config = {
        CONFIG_VERSION_KEY: CURRENT_VERSION,
        "pipeline": {
            "name": "tagged",
            "sources": [{"name": "s", "type": "csv",
                         "path": str(tmp_path / "in.csv")}],
            "target": {"type": "parquet",
                       "path": str(tmp_path / "out.parquet")},
        },
    }
    (tmp_path / "in.csv").write_text("id\n1\n", encoding="utf-8")
    normalized = etl.validate_config(config, tmp_path / "config.yaml")
    assert normalized[CONFIG_VERSION_KEY] == CURRENT_VERSION


def test_unknown_version_is_an_explicit_error(tmp_path):
    config = {
        CONFIG_VERSION_KEY: "9.9",
        "pipeline": {
            "name": "future",
            "sources": [{"name": "s", "type": "csv",
                         "path": str(tmp_path / "in.csv")}],
            "target": {"type": "parquet",
                       "path": str(tmp_path / "out.parquet")},
        },
    }
    (tmp_path / "in.csv").write_text("id\n1\n", encoding="utf-8")
    with pytest.raises(ConfigError) as excinfo:
        etl.validate_config(config, tmp_path / "config.yaml")
    assert "9.9" in str(excinfo.value)


def test_malformed_version_is_an_error():
    assert validate_version_key({"version": "v1"})
    assert validate_version_key({"version": 1})
    assert validate_version_key({"version": "1..0"})
    assert validate_version_key({"version": None})   # C2: explicit null


def test_project_config_yaml_still_validates():
    config = etl.load_config(PROJECT_ROOT / "config.yaml")
    assert detect_version(config) == LEGACY_VERSION
    normalized = etl.validate_config(config, PROJECT_ROOT / "config.yaml")
    assert normalized["pipeline"]["name"] == "integration_clients"


@pytest.fixture
def university_dw_config(monkeypatch):
    """The University DW example with placeholder credentials."""
    monkeypatch.setenv(
        "UNIV_MYSQL_DSN",
        "mysql+pymysql://user:pw@localhost:3306/src_informatique")
    monkeypatch.setenv("UNIV_MONGO_URI", "mongodb://localhost:27017")
    monkeypatch.setenv(
        "UNIV_POSTGRES_DSN",
        "postgresql+psycopg2://user:pw@localhost:5432/dw_universite")
    return etl.load_config(EXAMPLE_CONFIG)


def test_university_dw_example_still_validates(university_dw_config):
    assert detect_version(university_dw_config) == LEGACY_VERSION
    normalized = etl.validate_config(university_dw_config, EXAMPLE_CONFIG)
    assert len(normalized["pipeline"]["flows"]) == 16


def test_multi_flow_legacy_form_untouched_by_versioning(tmp_path,
                                                        monkeypatch):
    """A Multi-Flow configuration without version key validates as before."""
    csv_a = tmp_path / "a.csv"
    csv_a.write_text("id\n1\n", encoding="utf-8")
    config = {
        "pipeline": {
            "name": "multiflow",
            "flows": [
                {"name": "flow_a",
                 "sources": [{"name": "src", "type": "csv",
                              "path": str(csv_a)}],
                 "target": {"type": "parquet",
                            "path": str(tmp_path / "out_a.parquet")}},
            ],
        },
    }
    normalized = etl.validate_config(config, tmp_path / "config.yaml")
    assert [flow["name"] for flow in normalized["pipeline"]["flows"]] == \
        ["flow_a"]


# --------------------------------------------------------------------------- #
# Version detection and migration mechanics
# --------------------------------------------------------------------------- #


def test_detect_version_accepts_explicit_versions():
    assert detect_version({"version": "1.0"}) == "1.0"
    with pytest.raises(ConfigError):
        detect_version({"version": "not-a-version"})


def test_known_versions_and_migrations_start_empty():
    # No migration is registered out of the box: legacy == current, so
    # nothing needs rewriting.
    assert known_versions() == (CURRENT_VERSION,)
    assert registered_migrations() == ()
    assert migration_path(LEGACY_VERSION, CURRENT_VERSION) == ()


def test_migrate_document_same_version_returns_copy_without_mutating():
    document = {"pipeline": {"name": "x"}, "keep": [1, 2, 3]}
    migrated = migrate_document(document)
    assert migrated == {**document, CONFIG_VERSION_KEY: CURRENT_VERSION}
    assert CONFIG_VERSION_KEY not in document          # input untouched
    document["keep"].append(99)
    assert 99 not in migrated["keep"]                  # deep copy


def test_registered_migration_is_applied_once_and_in_order():
    calls: list[str] = []

    def _step_a(document):
        calls.append("a")
        return {**document, "migrated_a": True}

    def _step_b(document):
        calls.append("b")
        return {**document, "migrated_b": True}

    register_migration("1.0", "1.1", _step_a)
    register_migration("1.1", "1.2", _step_b)
    assert migration_path("1.0", "1.2") == (("1.0", "1.1"), ("1.1", "1.2"))
    migrated = migrate_document({"pipeline": {"name": "x"}}, "1.2")
    assert calls == ["a", "b"]
    assert migrated["migrated_a"] is True
    assert migrated["migrated_b"] is True
    assert migrated[CONFIG_VERSION_KEY] == "1.2"


def test_migration_never_mutates_the_input_document():
    document = {"pipeline": {"name": "x"}, "version": "1.0"}

    def _evil(document):
        document["pipeline"]["name"] = "CLOBBERED"
        return document

    register_migration("1.0", "1.1", _evil)
    migrated = migrate_document(document, "1.1")
    assert document["pipeline"]["name"] == "x"        # original untouched
    assert migrated["pipeline"]["name"] == "CLOBBERED"  # step output used


def test_migration_without_a_path_is_an_error():
    register_migration("1.0", "1.1", lambda doc: doc)
    with pytest.raises(ConfigError):
        migrate_document({"a": 1}, "1.5")
    with pytest.raises(ConfigError):
        migration_path("1.0", "1.5")


def test_migration_failure_is_reported_not_swallowed():
    def _broken(document):
        return "not a mapping"

    register_migration("1.0", "1.1", _broken)
    with pytest.raises(ConfigError) as excinfo:
        migrate_document({"a": 1}, "1.1")
    assert "did not return a mapping" in str(excinfo.value)
    assert "1.1" in str(excinfo.value)


def test_duplicate_migration_registration_is_rejected():
    register_migration("1.0", "1.1", lambda doc: doc)
    with pytest.raises(ValueError):
        register_migration("1.0", "1.1", lambda doc: doc)


def test_migration_error_does_not_change_the_original_document():
    register_migration("1.0", "1.1", lambda doc: "broken")
    document = {"pipeline": {"name": "x"}}
    with pytest.raises(ConfigError):
        migrate_document(document, "1.1")
    assert document == {"pipeline": {"name": "x"}}


# --------------------------------------------------------------------------- #
# C1: the validate_version_key "known older version" branch, exercised with
# SYNTHETIC versions. The real LEGACY/CURRENT relationship (both "1.0") is
# never changed: the tests temporarily point CURRENT_VERSION at a synthetic
# "1.1" and register an explicit migration, exactly the situation a future
# format bump will create.
# --------------------------------------------------------------------------- #


@pytest.fixture
def _synthetic_current_version(monkeypatch):
    """Pretend the current format version is '1.2' (legacy stays '1.0')."""
    import core.configuration.schema as schema_module
    monkeypatch.setattr(schema_module, "CURRENT_VERSION", "1.2")
    return schema_module


def test_known_older_version_with_registered_path_validates(
        _synthetic_current_version):
    # A full chain legacy -> intermediate -> current is registered.
    register_migration("1.0", "1.1", lambda doc: doc)
    register_migration("1.1", "1.2", lambda doc: doc)
    # A document declaring the intermediate version is KNOWN and a migration
    # path exists - so it validates without errors.
    assert validate_version_key({"version": "1.1"}) == []
    assert validate_version_key({"version": "1.0"}) == []          # legacy
    assert validate_version_key({"pipeline": {"name": "x"}}) == []  # no key


def test_known_older_version_without_a_path_is_reported(
        _synthetic_current_version):
    # '1.1' is known (a migration source was registered FROM it) but no
    # registered step leaves it towards the synthetic current version -
    # the validator must SAY so instead of silently accepting the file.
    register_migration("1.0", "1.1", lambda doc: doc)
    errors = validate_version_key({"version": "1.1"})
    assert len(errors) == 1
    assert "1.1" in errors[0] and "1.2" in errors[0]
    assert "migration" in errors[0].lower()


def test_synthetic_migration_execution_end_to_end(_synthetic_current_version):
    """Registration and execution of synthetic steps, independently."""
    calls: list[str] = []

    def _step_one(document):
        calls.append("one")
        return {**document, "upgraded_once": True}

    def _step_two(document):
        calls.append("two")
        return {**document, "upgraded_twice": True}

    register_migration("1.0", "1.1", _step_one)
    register_migration("1.1", "1.2", _step_two)
    document = {"version": "1.0", "pipeline": {"name": "x"}}
    migrated = migrate_document(document, "1.2")
    assert calls == ["one", "two"]                 # applied once, in order
    assert migrated["upgraded_once"] is True
    assert migrated["upgraded_twice"] is True
    assert migrated["version"] == "1.2"
    assert document["version"] == "1.0"            # input never mutated
    # The validator now accepts the original document because a path exists.
    assert validate_version_key(document) == []


# --------------------------------------------------------------------------- #
# YAML comments and round-trip behaviour
# --------------------------------------------------------------------------- #


def test_migration_preserves_yaml_comments(tmp_path):
    """Round-trip: migrating a commented document keeps its comments."""
    config_file = tmp_path / "commented.yaml"
    config_file.write_text(
        "# My pipeline configuration\n"
        "# (edited by hand, comments must survive)\n"
        "pipeline:\n"
        "  name: \"commented\"   # display name\n"
        "  sources:\n"
        "    - name: \"s\"\n"
        "      type: \"csv\"\n"
        "      path: \"in.csv\"\n"
        "  target:\n"
        "    type: \"parquet\"\n"
        "    path: \"out.parquet\"\n",
        encoding="utf-8")
    document = load_document(config_file)
    migrated = migrate_document(document, CURRENT_VERSION)
    text = dump_document(migrated)
    assert "# My pipeline configuration" in text
    assert "# display name" in text


# --------------------------------------------------------------------------- #
# Loading never rewrites files
# --------------------------------------------------------------------------- #


def test_loading_and_validation_never_rewrite_the_file(tmp_path):
    config_file = tmp_path / "config.yaml"
    original = (
        "pipeline:\n"
        "  name: \"untouched\"\n"
        "  sources:\n"
        "    - name: \"s\"\n"
        "      type: \"csv\"\n"
        "      path: \"in.csv\"\n"
        "  target:\n"
        "    type: \"parquet\"\n"
        "    path: \"out.parquet\"\n"
    )
    (tmp_path / "in.csv").write_text("id\n1\n", encoding="utf-8")
    config_file.write_text(original, encoding="utf-8")
    before = config_file.read_text(encoding="utf-8")

    config = etl.load_config(config_file)
    etl.validate_config(config, config_file)
    migrate_document(config)               # explicit migration, in memory

    assert config_file.read_text(encoding="utf-8") == before
