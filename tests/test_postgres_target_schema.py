"""Phase 3.3 LIVE PostgreSQL tests: destination schemas - SKIP by default.

These tests need a REAL PostgreSQL server and run only when
``SMARTETL_TEST_POSTGRES_DSN`` is set. They verify what the sqlite-backed
tests cannot: schema selection for the destination, the same table name in
two different schemas, the create_schema flag, and read-back previews from
a schema-qualified table. They create their own scratch schemas and drop
them afterwards; nothing outside those schemas is ever touched.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine, inspect, text

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from connectors import get_destination_connector  # noqa: E402

TEST_DSN = __import__("os").environ.get("SMARTETL_TEST_POSTGRES_DSN", "")

pytestmark = pytest.mark.skipif(
    not TEST_DSN,
    reason="SMARTETL_TEST_POSTGRES_DSN is not set - the live PostgreSQL "
           "destination schema tests are skipped (sqlite-backed tests cover "
           "the loading contract offline).",
)

SCHEMA_A = "smartetl_phase33_a"
SCHEMA_B = "smartetl_phase33_b"
TABLE = "customers_phase33"
DEFAULT_SCHEMA_TABLE = "customers_phase33_public"

FRAME = pd.DataFrame({
    "id": [1, 2, 3],
    "nom": ["Ali", "Sarah", "Marc"],
    "ville": ["Alger", "Paris", "Lyon"],
})


@pytest.fixture
def connector():
    return get_destination_connector("postgres")


def _cleanup():
    engine = create_engine(TEST_DSN)
    with engine.begin() as connection:
        for schema in (SCHEMA_A, SCHEMA_B):
            connection.execute(text(
                f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        connection.execute(text(
            f"DROP TABLE IF EXISTS public.{DEFAULT_SCHEMA_TABLE}"))
    engine.dispose()


@pytest.fixture(autouse=True)
def clean_schemas():
    _cleanup()
    yield
    _cleanup()


def _has_schema(schema: str) -> bool:
    """has_schema probe with a properly disposed engine (no leaked locks)."""
    engine = create_engine(TEST_DSN)
    try:
        return inspect(engine).has_schema(schema)
    finally:
        engine.dispose()


def _target(schema=None, table=TABLE, mode="append", create_schema=False):
    target = {"type": "postgres", "dsn": TEST_DSN, "table": table,
              "mode": mode}
    if schema is not None:
        target["schema"] = schema
    if create_schema:
        target["create_schema"] = True
    return target


def _prepare_table(schema, table=TABLE, rows=2):
    """Create the destination table beforehand (PostgreSQL never creates it).

    The prepared 'old' records use ids 90+, so they never clash with the
    FRAME ids (1, 2, 3) the tests append afterwards.
    """
    engine = create_engine(TEST_DSN)
    with engine.begin() as connection:
        if schema:
            connection.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema}"))
        qualified = f"{schema}.{table}" if schema else f"public.{table}"
        connection.execute(text(
            f"CREATE TABLE {qualified} ("
            "  id INTEGER PRIMARY KEY,"
            "  nom VARCHAR(150),"
            "  ville VARCHAR(80))"))
        for index in range(rows):
            old_id = 90 + index
            connection.execute(text(
                f"INSERT INTO {qualified} (id, nom, ville) "
                f"VALUES ({old_id}, 'old {old_id}', 'old city')"))
    engine.dispose()


def test_append_and_refresh_into_a_configured_schema(connector):
    _prepare_table(SCHEMA_A)
    normalized = connector.normalize_config(_target(SCHEMA_A))
    assert normalized["schema"] == SCHEMA_A
    appended = connector.load(FRAME, normalized, "append")
    assert appended.records_written == 3
    assert appended.records_removed is None
    assert appended.table == TABLE               # plain name, as before

    refreshed = connector.load(
        pd.DataFrame({"id": [10, 11], "nom": ["Lea", "Omar"],
                      "ville": ["Nice", "Oran"]}), normalized, "refresh")
    assert refreshed.records_removed == 5
    assert refreshed.details["schema"] == SCHEMA_A

    engine = create_engine(TEST_DSN)
    with engine.connect() as connection:
        count = connection.execute(text(
            f"SELECT count(*) FROM {SCHEMA_A}.{TABLE}")).scalar()
    engine.dispose()
    assert count == 2


def test_same_table_name_in_two_schemas_stays_isolated(connector):
    for schema in (SCHEMA_A, SCHEMA_B):
        _prepare_table(schema)
    connector.load(FRAME, connector.normalize_config(_target(SCHEMA_A)),
                   "append")
    connector.load(pd.DataFrame({"id": [30], "nom": ["Zoe"],
                                 "ville": ["Oran"]}),
                   connector.normalize_config(_target(SCHEMA_B)), "append")
    engine = create_engine(TEST_DSN)
    with engine.connect() as connection:
        count_a = connection.execute(text(
            f"SELECT count(*) FROM {SCHEMA_A}.{TABLE}")).scalar()
        count_b = connection.execute(text(
            f"SELECT count(*) FROM {SCHEMA_B}.{TABLE}")).scalar()
    engine.dispose()
    assert count_a == 5
    assert count_b == 3


def test_public_omitted_behaves_like_the_historical_default(connector):
    _prepare_table(None, table=DEFAULT_SCHEMA_TABLE)
    source_config = {"type": "postgres", "dsn": TEST_DSN,
                     "table": DEFAULT_SCHEMA_TABLE, "mode": "append"}
    normalized = connector.normalize_config(source_config)
    assert normalized["schema"] == "public"
    result = connector.load(FRAME, normalized, "append")
    assert result.records_written == 3
    engine = create_engine(TEST_DSN)
    with engine.connect() as connection:
        count = connection.execute(text(
            f"SELECT count(*) FROM public.{DEFAULT_SCHEMA_TABLE}")).scalar()
    engine.dispose()
    assert count == 5


def test_read_back_preview_of_a_schema_table(connector):
    _prepare_table(SCHEMA_A, rows=0)             # empty, to append into it
    normalized = connector.normalize_config(_target(SCHEMA_A))
    connector.load(FRAME, normalized, "append")
    preview = connector.preview_destination(normalized, limit=2)
    assert len(preview) == 2
    assert list(preview.columns) == ["id", "nom", "ville"]


def test_missing_schema_is_reported_and_only_explicitly_created(connector):
    # PostgreSQL requires the table to exist; the missing SCHEMA is refused
    # unless create_schema is explicitly set.
    with pytest.raises(etl.LoadError, match="does not exist"):
        connector.load(FRAME, connector.normalize_config(
            _target(SCHEMA_A, create_schema=False)), "append")
    assert not _has_schema(SCHEMA_A)

    # create_schema creates the SCHEMA, but still not the TABLE:
    with pytest.raises(etl.LoadError, match="does not exist"):
        connector.load(FRAME, connector.normalize_config(
            _target(SCHEMA_A, create_schema=True)), "append")
    assert _has_schema(SCHEMA_A)


def test_engine_run_uses_the_schema_and_read_back(tmp_path):
    """run() with a schema target loads into schema.table and reads back."""
    _prepare_table(SCHEMA_A, rows=0)             # empty, ids 1/2 do not clash
    clients = tmp_path / "clients.csv"
    clients.write_text("id;nom;ville\n1;Ali;Alger\n2;Sarah;Paris\n",
                       encoding="utf-8")
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "pipeline:\n"
        "  name: schema_probe\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ';'\n"
        "  transforms: []\n"
        f"  target:\n"
        f"    type: postgres\n"
        f"    dsn: \"{TEST_DSN}\"\n"
        f"    schema: {SCHEMA_A}\n"
        f"    table: {TABLE}\n"
        f"    mode: append\n",
        encoding="utf-8")
    summary = etl.run(config_path)
    assert summary["loaded"] == 2
    assert summary["destination"]["schema"] == SCHEMA_A
    assert summary["destination"]["kind"] == "database"
    assert summary["output_preview"]["source"] == "postgres"
    engine = create_engine(TEST_DSN)
    with engine.connect() as connection:
        count = connection.execute(text(
            f"SELECT count(*) FROM {SCHEMA_A}.{TABLE}")).scalar()
    engine.dispose()
    assert count == 2                            # 0 prepared + 2 loaded
