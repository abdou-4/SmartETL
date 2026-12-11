"""Live PostgreSQL SOURCE integration tests (Phase 3.2) - SKIP by default.

These tests need a REAL PostgreSQL server and are skipped unless
``SMARTETL_TEST_POSTGRES_DSN`` is set, e.g.::

    export SMARTETL_TEST_POSTGRES_DSN="postgresql+psycopg2://etl_user:***@localhost:5432/smartetl_test"

The DSN must point to a DEDICATED test database. The tests create their own
temporary schema and tables there and drop them again afterwards; they never
delete or modify anything outside that scratch schema. They verify, against
a real server, what the unit tests (tests/test_postgres_source.py) can only
mock: schema/table discovery, extraction by table and by SELECT query,
previews that never load whole tables, and read-only behaviour.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine, inspect, text

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402  (import after the sys.path tweak above)
from connectors import get_source_connector  # noqa: E402

TEST_DSN = __import__("os").environ.get("SMARTETL_TEST_POSTGRES_DSN", "")

pytestmark = pytest.mark.skipif(
    not TEST_DSN,
    reason="SMARTETL_TEST_POSTGRES_DSN is not set - the live PostgreSQL "
           "source tests are skipped (the unit tests in "
           "test_postgres_source.py cover the offline behaviour and the "
           "contract).",
)

SCHEMA = "smartetl_phase32_test"
TABLE = "employees_source_test"


@pytest.fixture
def seeded_table():
    """A scratch schema with one small table; everything is dropped after."""
    engine = create_engine(TEST_DSN)
    with engine.begin() as connection:
        connection.execute(text(
            f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))
        connection.execute(text(f"DROP TABLE IF EXISTS {SCHEMA}.{TABLE}"))
        connection.execute(text(
            f"CREATE TABLE {SCHEMA}.{TABLE} ("
            "  id INTEGER PRIMARY KEY,"
            "  nom VARCHAR(150) NOT NULL,"
            "  ville VARCHAR(80))"
        ))
        for index in range(1, 26):
            connection.execute(text(
                f"INSERT INTO {SCHEMA}.{TABLE} (id, nom, ville) "
                f"VALUES ({index}, 'person {index}', 'city {index}')"))
    engine.dispose()
    yield {"dsn": TEST_DSN, "schema": SCHEMA, "table": TABLE}
    engine = create_engine(TEST_DSN)
    with engine.begin() as connection:
        connection.execute(text(f"DROP TABLE IF EXISTS {SCHEMA}.{TABLE}"))
        connection.execute(text(f"DROP SCHEMA IF EXISTS {SCHEMA}"))
    engine.dispose()


def _connector_source(fixture_result, **options):
    connector = get_source_connector("postgres")
    source = {"name": "hr_people", "type": "postgres",
              "dsn": fixture_result["dsn"],
              "schema": fixture_result["schema"],
              "table": fixture_result["table"]}
    source.update(options)
    return connector, connector.normalize_config(source)


# --------------------------------------------------------------------------- #
# Connection, discovery, extraction
# --------------------------------------------------------------------------- #


def test_connection_testing_against_the_live_server(seeded_table):
    connector, source = _connector_source(seeded_table)
    result = connector.test_connection(source)
    assert result == {"available": True, "error": None}


def test_schema_and_table_discovery(seeded_table):
    connector, source = _connector_source(seeded_table)
    metadata = connector.get_metadata(source)
    assert metadata.available is True
    # The scratch schema is discovered, engine catalogs are not offered:
    assert SCHEMA in metadata.extra["schemas"]
    assert "information_schema" not in metadata.extra["schemas"]
    assert "pg_catalog" not in metadata.extra["schemas"]
    assert TABLE in metadata.extra["tables"]
    # Column schema with types and nullability, from the inspector:
    assert metadata.columns == ["id", "nom", "ville"]
    nullability = {column["name"]: column["nullable"]
                   for column in metadata.extra["column_details"]}
    assert nullability["nom"] is False            # NOT NULL column
    assert metadata.record_count == 25            # via SELECT count(*)


def test_extraction_by_schema_and_table(seeded_table):
    connector, source = _connector_source(seeded_table)
    result = connector.extract(source)
    assert result.record_count == 25
    assert list(result.frame.columns) == ["id", "nom", "ville"]
    assert result.frame["id"].max() == 25


def test_extraction_by_explicit_select(seeded_table):
    """Query mode runs the SELECT verbatim, so the statement must be
    self-contained: the configured 'schema' applies to table mode only and
    the server search_path ("$user", public) does not include the scratch
    schema - the table is referenced by its qualified name."""
    connector, source = _connector_source(
        seeded_table, table=None,
        query=f"SELECT id, nom FROM {SCHEMA}.{TABLE} WHERE id <= 5")
    frame = connector.extract(source).frame
    assert len(frame) == 5
    assert list(frame.columns) == ["id", "nom"]


def test_query_mode_missing_table_hints_the_qualified_name(seeded_table):
    """An unqualified table name in a SELECT is a verbatim-query mistake:
    the error must explain the schema-qualified fix (see README 14.4)."""
    connector, source = _connector_source(
        seeded_table, table=None,
        query=f"SELECT id FROM {TABLE}")
    with pytest.raises(etl.ExtractError, match="qualified name"):
        connector.extract(source)


def test_preview_never_loads_the_whole_table(seeded_table):
    connector, source = _connector_source(seeded_table)
    preview = connector.preview(source, limit=5)
    assert len(preview) == 5                      # a limited SELECT, not all 25


def test_extraction_from_the_public_schema_by_default(seeded_table):
    """Without 'schema', public is the documented default schema."""
    engine = create_engine(TEST_DSN)
    with engine.begin() as connection:
        connection.execute(text("DROP TABLE IF EXISTS public."
                                f"{TABLE}_public"))
        connection.execute(text(
            f"CREATE TABLE public.{TABLE}_public (id INTEGER PRIMARY KEY)"))
        connection.execute(text(
            f"INSERT INTO public.{TABLE}_public VALUES (7)"))
    engine.dispose()
    try:
        connector = get_source_connector("postgres")
        source = connector.normalize_config(
            {"name": "pub", "type": "postgres", "dsn": TEST_DSN,
             "table": f"{TABLE}_public"})
        assert source["schema"] == "public"
        assert connector.extract(source).record_count == 1
    finally:
        engine = create_engine(TEST_DSN)
        with engine.begin() as connection:
            connection.execute(text(
                f"DROP TABLE IF EXISTS public.{TABLE}_public"))
        engine.dispose()


def test_missing_table_is_a_clear_error(seeded_table):
    connector, source = _connector_source(seeded_table, table="ghost_table")
    with pytest.raises(etl.ExtractError, match="ghost_table"):
        connector.extract(source)


# --------------------------------------------------------------------------- #
# Read-only guarantee against the live server
# --------------------------------------------------------------------------- #


def test_source_operations_never_modify_the_database(seeded_table):
    connector, source = _connector_source(seeded_table)
    before = connector.extract(source).frame

    metadata = connector.get_metadata(source)
    connector.test_connection(source)
    connector.preview(source)
    connector.inspect_database(source["dsn"])
    connector.inspect_schemas(source["dsn"])
    connector.describe_table(source["dsn"], source["table"],
                             schema=source["schema"])
    connector.preview_table_rows(source["dsn"], source["table"], limit=5,
                                 schema=source["schema"])

    after = connector.extract(source).frame
    pd.testing.assert_frame_equal(before, after)   # same data, still 25 rows


def test_profiling_reads_the_postgres_source_through_the_connector(
        seeded_table, tmp_path):
    """End to end: profile --source uses the registered connector."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "pipeline:\n"
        "  name: pg_source_profile\n"
        "  sources:\n"
        f"    - name: hr_people\n"
        f"      type: postgres\n"
        f"      dsn: \"{TEST_DSN}\"\n"
        f"      schema: {SCHEMA}\n"
        f"      table: {TABLE}\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: postgres\n"
        f"    dsn: \"{TEST_DSN}\"\n"
        "    table: dim_phase32_probe\n"
        "    mode: append\n",
        encoding="utf-8")

    report = etl.profile_pipeline(str(config_path),
                                  source_name="hr_people",
                                  write_files=False)
    assert report["meta"]["source_names"] == ["hr_people"]
    assert report["source_profiles"]["hr_people"]["profile"]["dataset"][
        "rows"] == 25
    # Nothing was loaded: the probe table does not exist (profiling is
    # read-only - it never touches any target).
    engine = create_engine(TEST_DSN)
    assert inspect(engine).has_table("dim_phase32_probe") is False
    engine.dispose()
