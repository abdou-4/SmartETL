"""Phase 3.3 tests: hardened read-only SELECT policy + database-side previews.

- ``validate_select_query`` also rejects modifying constructs (DML/DDL
  keywords, WITH clauses, SELECT ... INTO) OUTSIDE string literals;
- ``wrap_query_with_limit`` / ``preview_query_rows`` push the preview row
  limit INTO the database instead of fetching the full result first;
- full extraction still runs the configured query unchanged.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from connectors.base import LoadError  # noqa: E402
from connectors.database import (preview_query_rows,  # noqa: E402
                                 validate_select_query,
                                 wrap_query_with_limit)


# --------------------------------------------------------------------------- #
# Hardened SELECT validation
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("query", [
    "SELECT id, nom FROM clients",
    "SELECT id FROM clients WHERE ville = 'Alger'",
    "SELECT a.id, b.nom FROM clients a JOIN orders b ON a.id = b.client_id",
    # string literals and comments must NOT trigger the keyword check:
    "SELECT status FROM events WHERE note = 'please do not delete this'",
    "SELECT id FROM clients -- created_at column lives here",
    "SELECT id, created_at FROM events",   # word boundary: no false positive
])
def test_valid_read_only_selects_are_accepted(query):
    assert validate_select_query(query, "s") == []


@pytest.mark.parametrize("query", [
    "INSERT INTO clients VALUES (1)",
    "UPDATE clients SET nom = 'x'",
    "DELETE FROM clients",
    "DROP TABLE clients",
    "TRUNCATE TABLE clients",
    "CREATE TABLE clients2 (id INTEGER)",
    "ALTER TABLE clients ADD COLUMN x INTEGER",
    "GRANT SELECT ON clients TO someone",
    "SELECT 1; DROP TABLE clients",
    # data-modifying CTE (PostgreSQL would execute the DELETE):
    "WITH gone AS (DELETE FROM clients RETURNING id) SELECT id FROM gone",
    # SELECT ... INTO creates/writes a target:
    "SELECT id INTO new_table FROM clients",
    "SELECT id FROM clients INTO OUTFILE '/tmp/x'",
    "CALL do_something()",
])
def test_modifying_constructs_are_rejected(query):
    errors = validate_select_query(query, "s")
    assert errors, f"expected {query!r} to be rejected"


def test_select_star_is_still_rejected():
    errors = validate_select_query("SELECT * FROM clients", "s")
    assert any("SELECT *" in error for error in errors)


# --------------------------------------------------------------------------- #
# Preview LIMIT pushdown
# --------------------------------------------------------------------------- #


def test_wrap_query_with_limit_wraps_and_validates():
    wrapped = wrap_query_with_limit("SELECT id, nom\nFROM clients", 5)
    assert wrapped == ("SELECT * FROM (SELECT id, nom FROM clients) "
                       "AS smartetl_preview LIMIT 5")
    with pytest.raises(LoadError, match="read-only SELECT policy"):
        wrap_query_with_limit("WITH gone AS (DELETE FROM clients RETURNING"
                              " id) SELECT id FROM gone", 5)


def test_preview_query_rows_pushes_the_limit_into_the_database(tmp_path,
                                                                monkeypatch):
    """The executed SQL carries the LIMIT: the database stops early."""
    database = tmp_path / "sources.db"
    connection = sqlite3.connect(database)
    connection.execute("CREATE TABLE clients (id INTEGER, nom TEXT)")
    connection.executemany("INSERT INTO clients VALUES (?, ?)",
                           [(index, f"person {index}") for index in range(30)])
    connection.commit()
    connection.close()
    dsn = f"sqlite:///{database}"

    captured: list[str] = []
    import connectors.database as database_module

    real_read = database_module.pd.read_sql_query

    def capturing_read(statement, con, *args, **kwargs):
        captured.append(str(statement))
        return real_read(statement, con, *args, **kwargs)

    monkeypatch.setattr(database_module.pd, "read_sql_query",
                        capturing_read)
    frame = preview_query_rows(dsn, "SELECT id, nom FROM clients", limit=5)

    assert len(frame) == 5                       # only 5 records come back
    assert len(captured) == 1
    assert "smartetl_preview" in captured[0]     # wrapped subquery
    assert "LIMIT 5" in captured[0]              # the database stops early


def test_preview_query_rows_reports_database_errors_sanitized(tmp_path):
    dsn = f"sqlite:///{tmp_path / 'missing.db'}"
    with pytest.raises(LoadError, match="Could not read a preview"):
        preview_query_rows(dsn, "SELECT id FROM clients", limit=5)
