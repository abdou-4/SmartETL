"""Phase 1.6 integration tests against a real PostgreSQL test database.

These tests are skipped unless SMARTETL_TEST_POSTGRES_DSN is set, e.g.:

    export SMARTETL_TEST_POSTGRES_DSN="postgresql+psycopg2://etl_user:***@localhost:5432/smartetl_test"

The DSN must point to a DEDICATED test database: the tests delete the content
of their table (real refreshes). The user's smartetl_target database is never
touched by the automated test suite.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine, inspect, text

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402  (import after the sys.path tweak above)

TEST_DSN = os.environ.get("SMARTETL_TEST_POSTGRES_DSN", "")

pytestmark = pytest.mark.skipif(
    not TEST_DSN,
    reason="SMARTETL_TEST_POSTGRES_DSN is not set - PostgreSQL integration "
           "tests are skipped (the SQLite-based tests in test_refresh.py "
           "already cover the transaction logic)",
)

TABLE = "dim_clients_phase16_test"

RECORDS = pd.DataFrame({
    "client_id": [1, 2, 3, 4, 5],
    "nom_complet": ["Ali Benali", "Sarah Cohen", "Marc Dupont", "Lea Martin",
                    "Omar Haddad"],
    "email": ["ali@mail.com", "sarah@mail.com", "marc@mail.com",
              "lea@mail.com", "omar@mail.com"],
    "ville": ["Alger", "Paris", "Lyon", "Nice", "Oran"],
})


@pytest.fixture
def clean_table():
    """Create the dedicated test table, drop it after the test."""
    engine = create_engine(TEST_DSN)
    with engine.begin() as connection:
        connection.execute(text(
            f"CREATE TABLE IF NOT EXISTS {TABLE} ("
            "  client_id INTEGER PRIMARY KEY,"
            "  nom_complet VARCHAR(150),"
            "  email VARCHAR(150),"
            "  ville VARCHAR(80))"
        ))
    engine.dispose()
    yield
    engine = create_engine(TEST_DSN)
    with engine.begin() as connection:
        connection.execute(text(f"DROP TABLE IF EXISTS {TABLE}"))
    engine.dispose()


def _count() -> int:
    engine = create_engine(TEST_DSN)
    with engine.connect() as connection:
        count = connection.execute(text(f"SELECT count(*) FROM {TABLE}")).scalar()
    engine.dispose()
    return count


def test_first_refresh_loads_five_records(clean_table):
    result = etl.load_postgres_refresh(RECORDS, TEST_DSN, TABLE)
    # Phase 3.3: the result also reports the effective schema (the default
    # 'public' behaves exactly like the historical unqualified access).
    assert result == {"before": 0, "deleted": 0, "inserted": 5,
                      "committed": True, "final_count": 5,
                      "schema": "public"}
    assert _count() == 5


def test_second_refresh_succeeds_without_duplicate_errors(clean_table):
    etl.load_postgres_refresh(RECORDS, TEST_DSN, TABLE)
    result = etl.load_postgres_refresh(RECORDS, TEST_DSN, TABLE)
    assert result["before"] == 5 and result["inserted"] == 5
    assert _count() == 5  # exactly five rows, no duplicates


def test_failed_refresh_rolls_back_postgresql_transaction(clean_table):
    etl.load_postgres_refresh(RECORDS, TEST_DSN, TABLE)
    broken = pd.DataFrame({"client_id": [9, 9],
                           "nom_complet": ["X", "Y"],
                           "email": ["x@mail.com", "y@mail.com"],
                           "ville": ["Alger", "Paris"]})
    with pytest.raises(etl.LoadError, match="rolled back"):
        etl.load_postgres_refresh(broken, TEST_DSN, TABLE)
    assert _count() == 5  # the deleted rows were restored by the rollback


def test_postgresql_schema_and_primary_key_survive_refresh(clean_table):
    etl.load_postgres_refresh(RECORDS, TEST_DSN, TABLE)
    engine = create_engine(TEST_DSN)
    columns = inspect(engine).get_columns(TABLE)
    pk = inspect(engine).get_pk_constraint(TABLE)
    engine.dispose()
    assert [column["name"] for column in columns] == \
        ["client_id", "nom_complet", "email", "ville"]
    assert set(pk.get("constrained_columns") or []) == {"client_id"}
