"""Unit tests for the Phase 1 transformations.

No MySQL or PostgreSQL server is needed: every test uses small in-memory
DataFrames. The load test at the end uses a temporary SQLite file only to check
the mechanics of load_postgres (column mapping, append, row count) - it does
NOT replace a real PostgreSQL integration test.
"""

import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

# Make the project root (the folder containing etl.py) importable when the
# tests are run with `pytest` from the project root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402  (import after the sys.path tweak above)


# --------------------------------------------------------------------------- #
# Fixtures and helpers
# --------------------------------------------------------------------------- #


@pytest.fixture
def sample() -> pd.DataFrame:
    """Small frame that reproduces the sample data of the assignment."""
    return pd.DataFrame(
        {
            "id": [4, 5, 1, 2, 3, 3],
            "nom": [" David Lee ", "Emma Petit", "Alice Dupont", "Bob Martin",
                    "Carlos Ruiz", "Carlos Ruiz"],
            "email": [" DAVID@EXAMPLE.COM ", "emma@example.com", "alice@example.com",
                      "bob@example.com", "carlos@example.com", "carlos@example.com"],
            "ville": ["Marseille", "Nice", "Paris", "Lyon", "Madrid", "Madrid"],
            "extra": ["x", "y", "z", "t", "u", "v"],
        }
    )


@pytest.fixture
def with_missing() -> pd.DataFrame:
    """Frame with a real missing value (None) in a text column."""
    return pd.DataFrame(
        {
            "id": [1, 2],
            "nom": ["  Alice  ", None],
            "email": ["A@B.COM", None],
        }
    )


# --------------------------------------------------------------------------- #
# Individual transformations
# --------------------------------------------------------------------------- #


def test_select_columns(sample):
    result = etl.select_columns(sample, columns=["id", "nom"])
    assert list(result.columns) == ["id", "nom"]
    assert len(result) == len(sample)


def test_select_columns_reorders(sample):
    result = etl.select_columns(sample, columns=["nom", "id"])
    assert list(result.columns) == ["nom", "id"]


def test_rename(sample):
    result = etl.rename(sample, mapping={"nom": "nom_complet"})
    assert "nom_complet" in result.columns
    assert "nom" not in result.columns
    assert result.loc[0, "nom_complet"] == " David Lee "


def test_trim(sample):
    result = etl.trim(sample, columns=["nom", "email"])
    assert result.loc[0, "nom"] == "David Lee"
    assert result.loc[0, "email"] == "DAVID@EXAMPLE.COM"


def test_lower(sample):
    result = etl.lower(sample, columns=["email"])
    # Only the case changes: the surrounding spaces are the job of 'trim'.
    assert result.loc[0, "email"] == " david@example.com "
    assert result.loc[2, "email"] == "alice@example.com"


def test_trim_preserves_missing_values(with_missing):
    """A missing value must stay missing, never become the string 'nan'."""
    result = etl.trim(with_missing, columns=["nom", "email"])
    assert pd.isna(result.loc[1, "nom"])
    assert pd.isna(result.loc[1, "email"])
    assert result.loc[1, "nom"] != "nan"


def test_lower_preserves_missing_values(with_missing):
    result = etl.lower(with_missing, columns=["nom", "email"])
    assert pd.isna(result.loc[1, "email"])
    assert result.loc[1, "email"] != "nan"


def test_trim_does_not_change_numbers(sample):
    result = etl.trim(sample, columns=["id"])
    assert result["id"].tolist() == sample["id"].tolist()


def test_deduplicate_with_subset():
    frame = pd.DataFrame(
        {"id": [1, 1, 2], "nom": ["Alice", "Alice", "Bob"]}
    )
    result = etl.deduplicate(frame, subset=["id"])
    assert len(result) == 2
    assert result["id"].tolist() == [1, 2]


def test_deduplicate_without_subset():
    frame = pd.DataFrame({"id": [1, 1], "nom": ["Alice", "Alice"]})
    result = etl.deduplicate(frame)
    assert len(result) == 1


def test_deduplicate_keeps_first_occurrence():
    frame = pd.DataFrame({"id": [1, 1], "ville": ["Paris", "Lyon"]})
    result = etl.deduplicate(frame, subset=["id"])
    assert result.loc[0, "ville"] == "Paris"


# --------------------------------------------------------------------------- #
# apply_transforms
# --------------------------------------------------------------------------- #


def test_apply_transforms_in_configured_order(sample):
    steps = [
        {"step": "select_columns", "columns": ["id", "nom", "email", "ville"]},
        {"step": "rename", "mapping": {"nom": "nom_complet"}},
        {"step": "trim", "columns": ["nom_complet", "email"]},
        {"step": "lower", "columns": ["email"]},
        {"step": "deduplicate", "subset": ["id"]},
    ]
    result = etl.apply_transforms(sample, steps)

    assert list(result.columns) == ["id", "nom_complet", "email", "ville"]
    assert len(result) == 5
    assert result.loc[0, "nom_complet"] == "David Lee"
    assert result.loc[0, "email"] == "david@example.com"


def test_apply_transforms_does_not_modify_input(sample):
    before = sample.copy()
    etl.apply_transforms(sample, [{"step": "rename", "mapping": {"nom": "x"}}])
    pd.testing.assert_frame_equal(sample, before)


def test_unknown_transformation():
    with pytest.raises(etl.TransformError, match="Unknown transformation 'explode'"):
        etl.apply_transforms(pd.DataFrame({"id": [1]}), [{"step": "explode"}])


def test_unknown_option_is_rejected():
    with pytest.raises(etl.TransformError, match="unsupported option"):
        etl.apply_transforms(
            pd.DataFrame({"id": [1]}),
            [{"step": "select_columns", "column": ["id"]}],
        )


def test_missing_column_in_select_columns():
    with pytest.raises(etl.TransformError, match="not found: ville"):
        etl.select_columns(pd.DataFrame({"id": [1]}), columns=["id", "ville"])


def test_missing_column_in_trim():
    with pytest.raises(etl.TransformError, match="'trim'"):
        etl.trim(pd.DataFrame({"id": [1]}), columns=["nom"])


def test_missing_column_in_rename():
    with pytest.raises(etl.TransformError, match="not found: nom"):
        etl.rename(pd.DataFrame({"id": [1]}), mapping={"nom": "nom_complet"})


def test_missing_column_in_deduplicate():
    with pytest.raises(etl.TransformError, match="not found: id"):
        etl.deduplicate(pd.DataFrame({"nom": ["a"]}), subset=["id"])


def test_missing_columns_are_listed():
    with pytest.raises(etl.TransformError, match="Available columns: id, nom"):
        etl.select_columns(
            pd.DataFrame({"id": [1], "nom": ["a"]}), columns=["ville"]
        )


def test_step_without_name_is_rejected():
    with pytest.raises(etl.TransformError, match="must be a mapping"):
        etl.apply_transforms(pd.DataFrame({"id": [1]}), ["rename"])


# --------------------------------------------------------------------------- #
# Bonus transformations
# --------------------------------------------------------------------------- #


def test_filter_equals():
    frame = pd.DataFrame({"id": [1, 2, 3], "ville": ["Paris", "Lyon", "Paris"]})
    result = etl.filter(frame, column="ville", equals="Paris")
    assert result["id"].tolist() == [1, 3]


def test_filter_in():
    frame = pd.DataFrame({"id": [1, 2, 3], "ville": ["Paris", "Lyon", "Madrid"]})
    result = etl.filter(frame, column="ville", **{"in": ["Paris", "Madrid"]})
    assert result["id"].tolist() == [1, 3]


def test_add_column():
    frame = pd.DataFrame({"id": [1, 2]})
    result = etl.add_column(frame, name="source", value="csv")
    assert result["source"].tolist() == ["csv", "csv"]


# --------------------------------------------------------------------------- #
# Configuration (no database needed)
# --------------------------------------------------------------------------- #


def _write_config(tmp_path, body: str) -> Path:
    path = tmp_path / "config.yaml"
    path.write_text(body, encoding="utf-8")
    return path


# --------------------------------------------------------------------------- #
# Extraction of the shipped sample file (no database needed)
# --------------------------------------------------------------------------- #


def test_extract_csv_reads_the_sample_file():
    project_root = Path(__file__).resolve().parents[1]
    frame = etl.extract_csv(project_root / "clients.csv", separator=";")
    assert len(frame) == 2
    assert list(frame.columns) == ["id", "nom", "email", "ville"]
    assert frame.loc[0, "nom"] == " David Lee "  # not cleaned yet
    assert frame.loc[0, "email"] == " DAVID@EXAMPLE.COM "


def test_extract_csv_missing_file(tmp_path):
    with pytest.raises(etl.ExtractError, match="CSV file not found"):
        etl.extract_csv(tmp_path / "ghost.csv")


def test_shipped_config_produces_five_records(monkeypatch):
    """The 3 MySQL rows + 2 CSV rows -> 5 rows after the configured steps.

    The MySQL rows are recreated in memory (no server available here); the
    transformations come from the real config.yaml of the project.
    """
    project_root = Path(__file__).resolve().parents[1]
    config_path = project_root / "config.yaml"
    monkeypatch.setenv("MYSQL_DSN", "mysql+pymysql://u:p@localhost/db")
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")

    config = etl.validate_config(etl.load_config(config_path), config_path)
    assert [step["step"] for step in config["pipeline"]["transforms"]] == [
        "select_columns", "rename", "trim", "lower", "deduplicate"
    ]

    mysql_rows = pd.DataFrame(
        {
            "id": [1, 2, 3],
            "nom": ["Alice Dupont", "Bob Martin", "Carlos Ruiz"],
            "email": ["alice@example.com", "bob@example.com", "carlos@example.com"],
            "ville": ["Paris", "Lyon", "Madrid"],
        }
    )
    csv_source = next(source for source in config["pipeline"]["sources"]
                      if source["type"] == "csv")
    csv_rows = etl.extract_csv(csv_source["path"], csv_source["separator"])

    combined = pd.concat([mysql_rows, csv_rows], ignore_index=True)
    result = etl.apply_transforms(combined, config["pipeline"]["transforms"])

    assert len(result) == 5
    assert list(result.columns) == ["id", "nom_complet", "email", "ville"]
    assert result["id"].tolist() == [1, 2, 3, 4, 5]
    assert result.loc[3, "nom_complet"] == "David Lee"
    assert result.loc[3, "email"] == "david@example.com"
    assert result.loc[3, "ville"] == "Marseille"

    # The target mapping renames id -> client_id before loading.
    mapping = config["pipeline"]["target"]["column_mapping"]
    assert list(result.rename(columns=mapping).columns) == [
        "client_id", "nom_complet", "email", "ville"
    ]


VALID_CONFIG = """
pipeline:
  name: "test_pipeline"
  sources:
    - name: "people"
      type: "csv"
      path: "people.csv"
      separator: ";"
  transforms:
    - step: "trim"
      columns: ["nom"]
  target:
    type: "postgres"
    dsn: "${POSTGRES_DSN}"
    table: "dim_people"
    mode: "append"
    column_mapping:
      id: "person_id"
"""


# --------------------------------------------------------------------------- #
# Configuration validation of transformation parameters
# (malformed steps must be rejected before the pipeline runs)
# --------------------------------------------------------------------------- #


@pytest.fixture
def pg_env(monkeypatch):
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")


def test_select_columns_without_columns_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "select_columns"\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError,
                       match="step 1 \\('select_columns'\\).*'columns' is required"):
        etl.validate_config(etl.load_config(path), path)


def test_select_columns_with_non_string_column_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "select_columns"\n      columns: ["id", 2]\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match="only non-empty strings"):
        etl.validate_config(etl.load_config(path), path)


def test_select_columns_with_empty_list_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "select_columns"\n      columns: []\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match="'columns' is required"):
        etl.validate_config(etl.load_config(path), path)


def test_rename_with_non_string_mapping_value_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "rename"\n      mapping:\n        nom: 1\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match="keys and values must be strings"):
        etl.validate_config(etl.load_config(path), path)


def test_rename_without_mapping_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "rename"\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match="'mapping' is required"):
        etl.validate_config(etl.load_config(path), path)


def test_trim_without_columns_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "trim"\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match="step 1 \\('trim'\\)"):
        etl.validate_config(etl.load_config(path), path)


def test_lower_with_invalid_columns_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "lower"\n      columns: "nom"\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match="'columns' is required"):
        etl.validate_config(etl.load_config(path), path)


def test_deduplicate_with_invalid_subset_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "deduplicate"\n      subset: 5\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match="'subset' must be a non-empty list"):
        etl.validate_config(etl.load_config(path), path)


def test_deduplicate_without_subset_is_accepted(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "deduplicate"\n',
    )
    path = _write_config(tmp_path, body)
    config = etl.validate_config(etl.load_config(path), path)
    assert config["pipeline"]["transforms"][0]["step"] == "deduplicate"


def test_filter_without_column_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "filter"\n      equals: "Paris"\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match="'column' is required"):
        etl.validate_config(etl.load_config(path), path)


def test_filter_without_equals_or_in_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "filter"\n      column: "ville"\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError,
                       match="requires 'equals' \\(one value\\) or 'in'"):
        etl.validate_config(etl.load_config(path), path)


def test_filter_with_both_equals_and_in_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "filter"\n      column: "ville"\n      equals: "Paris"\n'
        '      in: ["Lyon"]\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match="not both"):
        etl.validate_config(etl.load_config(path), path)


def test_filter_with_non_list_in_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "filter"\n      column: "ville"\n      in: "Paris"\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match="'in' must be a list"):
        etl.validate_config(etl.load_config(path), path)


def test_add_column_with_empty_name_is_rejected(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "add_column"\n      name: ""\n      value: "x"\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match="'name' is required"):
        etl.validate_config(etl.load_config(path), path)


def test_error_message_names_the_problematic_step(tmp_path, pg_env):
    """The message must identify the failing YAML step by index and name."""
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "rename"\n      mapping: {nom: "nom_complet"}\n'
        '    - step: "trim"\n',
    )
    path = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError,
                       match="Transform step 2 \\('trim'\\).*'columns' is required"):
        etl.validate_config(etl.load_config(path), path)


def test_valid_filter_and_add_column_steps_are_accepted(tmp_path, pg_env):
    body = VALID_CONFIG.replace(
        '    - step: "trim"\n      columns: ["nom"]\n',
        '    - step: "filter"\n      column: "ville"\n      equals: "Paris"\n'
        '    - step: "add_column"\n      name: "source"\n      value: "csv"\n',
    )
    path = _write_config(tmp_path, body)
    config = etl.validate_config(etl.load_config(path), path)
    assert [step["step"] for step in config["pipeline"]["transforms"]] == [
        "filter", "add_column"
    ]


def test_valid_config_is_normalised(tmp_path, monkeypatch):
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")
    path = _write_config(tmp_path, VALID_CONFIG)

    config = etl.validate_config(etl.load_config(path), path)

    assert config["pipeline"]["name"] == "test_pipeline"
    assert config["pipeline"]["sources"][0]["path"] == str(tmp_path / "people.csv")
    assert config["pipeline"]["sources"][0]["separator"] == ";"
    assert config["pipeline"]["target"]["dsn"] == "postgresql+psycopg2://u:p@localhost/db"
    assert config["pipeline"]["target"]["mode"] == "append"


def test_relative_csv_path_is_resolved_from_config_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")
    sub = tmp_path / "conf"
    sub.mkdir()
    path = _write_config(sub, VALID_CONFIG)

    config = etl.validate_config(etl.load_config(path), path)

    assert config["pipeline"]["sources"][0]["path"] == str(sub / "people.csv")


def test_missing_config_file(tmp_path):
    with pytest.raises(etl.ConfigError, match="Configuration file not found"):
        etl.load_config(tmp_path / "nope.yaml")


def test_missing_env_variable(tmp_path, monkeypatch):
    monkeypatch.delenv("POSTGRES_DSN", raising=False)
    path = _write_config(tmp_path, VALID_CONFIG)

    with pytest.raises(etl.ConfigError, match="'POSTGRES_DSN'.*is not set"):
        etl.validate_config(etl.load_config(path), path)


def test_unsupported_source_type(tmp_path, monkeypatch):
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")
    body = VALID_CONFIG.replace('type: "csv"', 'type: "oracle"')
    path = _write_config(tmp_path, body)

    with pytest.raises(etl.ConfigError, match="unsupported type 'oracle'"):
        etl.validate_config(etl.load_config(path), path)


def test_unsupported_target_mode(tmp_path, monkeypatch):
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")
    # 'overwrite' is a Parquet-only mode: the PostgreSQL destination has
    # never declared it (Phase 3.4 added 'upsert', not 'overwrite').
    body = VALID_CONFIG.replace('mode: "append"', 'mode: "overwrite"')
    path = _write_config(tmp_path, body)

    with pytest.raises(etl.ConfigError, match="unsupported value 'overwrite'"):
        etl.validate_config(etl.load_config(path), path)


def test_select_star_is_rejected(tmp_path, monkeypatch):
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")
    monkeypatch.setenv("MYSQL_DSN", "mysql+pymysql://u:p@localhost/db")
    body = """
pipeline:
  name: "test_pipeline"
  sources:
    - name: "people"
      type: "mysql"
      dsn: "${MYSQL_DSN}"
      query: "SELECT * FROM people"
  target:
    type: "postgres"
    dsn: "${POSTGRES_DSN}"
    table: "dim_people"
"""
    path = _write_config(tmp_path, body)

    with pytest.raises(etl.ConfigError, match="SELECT \\*"):
        etl.validate_config(etl.load_config(path), path)


def test_missing_required_key(tmp_path, monkeypatch):
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")
    body = VALID_CONFIG.replace('    table: "dim_people"\n', "")
    path = _write_config(tmp_path, body)

    with pytest.raises(etl.ConfigError, match="'target.table' is required"):
        etl.validate_config(etl.load_config(path), path)


def test_all_errors_reported_at_once(tmp_path):
    body = "pipeline:\n  name: ''\n"
    path = _write_config(tmp_path, body)

    with pytest.raises(etl.ConfigError) as excinfo:
        etl.validate_config(etl.load_config(path), path)
    message = str(excinfo.value)
    assert "'pipeline.name' is required" in message
    assert "'pipeline.sources' must be a non-empty list" in message


# --------------------------------------------------------------------------- #
# Load mechanics (SQLite stand-in, not a real PostgreSQL test)
# --------------------------------------------------------------------------- #


def test_load_mechanics_with_sqlite(tmp_path):
    """Check column mapping, append mode and the returned row count.

    SQLite is used only because no PostgreSQL server is available in the test
    environment; the PostgreSQL driver is exercised by running the real
    pipeline with POSTGRES_DSN set.
    """
    database = tmp_path / "target.db"
    engine = create_engine(f"sqlite:///{database}")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE dim_people (person_id INTEGER, nom VARCHAR(100))"
        ))
    engine.dispose()

    frame = pd.DataFrame({"id": [1, 2], "nom": ["Alice", "Bob"]})
    dsn = f"sqlite:///{database}"

    written = etl.load_postgres(frame, dsn, "dim_people",
                                column_mapping={"id": "person_id"})
    assert written == 2

    check = create_engine(dsn)
    with check.connect() as connection:
        rows = connection.execute(text("SELECT person_id, nom FROM dim_people")).fetchall()
    check.dispose()

    assert [tuple(row) for row in rows] == [(1, "Alice"), (2, "Bob")]

    # A second call appends instead of replacing the table.
    written_again = etl.load_postgres(frame, dsn, "dim_people",
                                      column_mapping={"id": "person_id"})
    assert written_again == 2


def test_load_rejects_unknown_mapping_column(tmp_path):
    frame = pd.DataFrame({"id": [1]})
    with pytest.raises(etl.LoadError, match="unknown column"):
        etl.load_postgres(frame, "sqlite://", "dim_people",
                          column_mapping={"person_id": "id"})


def test_load_rejects_missing_table(tmp_path):
    frame = pd.DataFrame({"id": [1]})
    with pytest.raises(etl.LoadError, match="does not exist"):
        etl.load_postgres(frame, f"sqlite:///{tmp_path / 'empty.db'}", "ghost_table")
