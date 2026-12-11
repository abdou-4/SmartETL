"""Release-hardening tests (Phase 5): error messages never leak sensitive data.

Database drivers and unexpected exceptions can echo SQL bind parameters,
record contents (emails, names), passwords and connection URLs. These tests
simulate such errors with SYNTHETIC values only - no real credential, no real
customer data - and prove that:

- the shared error normalizer (``connectors.database``) removes the
  sensitive segments while keeping the safe diagnostic context;
- connector error messages (MySQL source, database previews, DuckDB
  destination) are normalized, not raw driver dumps;
- the CLI formats unexpected errors without a raw traceback;
- the Streamlit profiling page never stores a raw exception in its
  session state.

All values used here are synthetic test fixtures (``.test`` domain,
``SENSITIVE_TEST_*`` placeholders).
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy.exc import SQLAlchemyError
from streamlit.testing.v1 import AppTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402  (import after the sys.path tweak above)
import etl  # noqa: E402
from connectors import database as db_helpers  # noqa: E402
from connectors import duckdb_target, mysql_source  # noqa: E402

# Synthetic sensitive values (never real data).
SENSITIVE_EMAIL = "alice.private@example.test"
SENSITIVE_PASSWORD = "SENSITIVE_TEST_PASSWORD_123"
SENSITIVE_API_KEY = "SENSITIVE_TEST_API_KEY_456"
SENSITIVE_PARAMETER = "SENSITIVE_SQL_PARAMETER_789"

SENSITIVE = (SENSITIVE_EMAIL, SENSITIVE_PASSWORD, SENSITIVE_API_KEY,
             SENSITIVE_PARAMETER)

# A realistic SQLAlchemy-wrapped PostgreSQL error: the exception class and
# constraint name are the SAFE context; the statement, the bind parameters
# and the DETAIL line carry the sensitive values.
UNIQUE_VIOLATION = (
    '(psycopg2.errors.UniqueViolation) duplicate key value violates unique '
    'constraint "dim_clients_email_key"\n'
    f"DETAIL:  Key (email)=({SENSITIVE_EMAIL}) already exists.\n"
    "CONTEXT:  COPY dim_clients, line 2, column email: "
    f"'{SENSITIVE_EMAIL}'\n"
    "[SQL: INSERT INTO dim_clients (client_id, nom_complet, email) VALUES "
    "(%(client_id)s, %(nom_complet)s, %(email)s)\n"
    f"[parameters: {{'client_id': 7, 'nom_complet': '{SENSITIVE_PARAMETER}', "
    f"'email': '{SENSITIVE_EMAIL}'}}]\n"
    "(Background on this error at: https://sqlalche.me/e/14/gvkj)"
)


# --------------------------------------------------------------------------- #
# Shared error normalizer (connectors/database.py)
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("message", [UNIQUE_VIOLATION])
def test_sqlalchemy_sql_and_parameter_segments_are_removed(message):
    clean = db_helpers.sanitize_connection_error(message)

    for value in SENSITIVE:
        assert value not in clean
    # The statement text and the documentation link are gone too.
    assert "[SQL:" not in clean
    assert "[parameters:" not in clean
    assert "sqlalche.me" not in clean


def test_safe_diagnostic_context_survives():
    clean = db_helpers.sanitize_connection_error(UNIQUE_VIOLATION)

    # Exception class, driver context and constraint name stay visible.
    assert "psycopg2.errors.UniqueViolation" in clean
    assert "duplicate key value violates unique constraint" in clean
    assert "dim_clients_email_key" in clean


def test_postgres_detail_and_context_lines_are_removed():
    clean = db_helpers.sanitize_error_text(UNIQUE_VIOLATION)

    assert "DETAIL:" not in clean
    assert "CONTEXT:" not in clean
    assert SENSITIVE_EMAIL not in clean


def test_mysql_duplicate_entry_value_is_masked_but_code_stays():
    message = ('(1062, "Duplicate entry '
               f"'{SENSITIVE_EMAIL}'"
               " for key 'clients.email')") \
        + f"\n[parameters: ('{SENSITIVE_EMAIL}',)]\n[SQL: INSERT INTO clients]"
    clean = db_helpers.sanitize_connection_error(message)

    assert SENSITIVE_EMAIL not in clean
    assert "1062" in clean                       # driver error code survives
    assert "clients.email" in clean              # constraint name survives
    assert "Duplicate entry '***' for key" in clean


def test_connection_url_password_is_masked_username_stays():
    dirty = ("Connection failed for "
             "postgresql+psycopg2://etl_user:"
             f"{SENSITIVE_PASSWORD}@localhost:5432/db")
    clean = db_helpers.sanitize_connection_error(dirty)

    assert SENSITIVE_PASSWORD not in clean
    assert "etl_user" in clean
    assert "localhost:5432/db" in clean
    assert "***" in clean


def test_long_driver_error_is_bounded():
    clean = db_helpers.sanitize_connection_error("x" * 5_000)
    assert len(clean) <= db_helpers.ERROR_MESSAGE_LIMIT


def test_project_multi_line_errors_keep_their_structure():
    """Project-built diagnostics (already safe) must not be truncated."""
    message = ("Preview refused: the configured query does not pass the "
               "read-only SELECT policy.\n"
               "- Source 'preview': the SELECT must be a single, explicit "
               "SELECT statement.\n"
               "- Source 'preview': SELECT * is not allowed.")
    clean = db_helpers.sanitize_error_text(message)
    assert clean == message


def test_api_key_in_error_text_is_not_amplified():
    # The normalizer is structural: it does NOT hide arbitrary strings (that
    # would destroy diagnostics). It guarantees that structured driver
    # segments - the place where record values appear - are removed.
    clean = db_helpers.sanitize_connection_error(
        f"(psycopg2.errors.UniqueViolation) duplicate key ...\n"
        f"[parameters: {{'api_key': '{SENSITIVE_API_KEY}'}}]")
    assert SENSITIVE_API_KEY not in clean


# --------------------------------------------------------------------------- #
# Interface helper (app.py) delegates to the same normalizer
# --------------------------------------------------------------------------- #


def test_app_sanitize_error_removes_sensitive_segments():
    clean = app.sanitize_error(UNIQUE_VIOLATION)

    for value in SENSITIVE:
        assert value not in clean
    assert "psycopg2.errors.UniqueViolation" in clean


def test_app_sanitize_error_still_masks_url_passwords():
    dirty = (f"mysql+pymysql://etl_user:{SENSITIVE_PASSWORD}"
             "@localhost:3306/db")
    clean = app.sanitize_error(dirty)

    assert SENSITIVE_PASSWORD not in clean
    assert "***" in clean
    assert "etl_user" in clean


def test_app_sanitize_error_keeps_multi_line_project_diagnostics():
    message = "Config problem A.\nConfig problem B."
    assert app.sanitize_error(message) == message


# --------------------------------------------------------------------------- #
# Connector error paths (raw driver exceptions are normalized)
# --------------------------------------------------------------------------- #


def test_mysql_source_error_is_sanitized(monkeypatch):
    def fake_create_engine(dsn):
        raise SQLAlchemyError(
            "(pymysql.err.OperationalError) (1054, \"Unknown column "
            f"'{SENSITIVE_EMAIL}' in 'where clause'\")\n"
            f"[SQL: SELECT * FROM clients WHERE email = '{SENSITIVE_EMAIL}']\n"
            f"[parameters: ('{SENSITIVE_EMAIL}',)]")

    monkeypatch.setattr(mysql_source, "create_engine", fake_create_engine)

    with pytest.raises(etl.ExtractError) as excinfo:
        mysql_source.extract_mysql("mysql+pymysql://u:" + SENSITIVE_PASSWORD +
                                   "@localhost:3306/db", "SELECT 1")

    message = str(excinfo.value)
    for value in SENSITIVE:
        assert value not in message
    assert "MySQL query failed." in message          # actionable description
    assert "Original error:" in message              # safe context retained


def test_database_preview_error_is_sanitized(monkeypatch):
    def fake_create_engine(dsn):
        raise SQLAlchemyError(
            '(psycopg2.errors.UndefinedTable) relation "missing_table" does '
            "not exist\n"
            f"[SQL: SELECT * FROM missing_table WHERE email = "
            f"'{SENSITIVE_EMAIL}']\n"
            f"[parameters: ('{SENSITIVE_EMAIL}',)]")

    monkeypatch.setattr(db_helpers, "create_engine", fake_create_engine)

    with pytest.raises(etl.LoadError) as excinfo:
        db_helpers.preview_database_table(
            f"postgresql+psycopg2://u:{SENSITIVE_PASSWORD}@localhost:5432/db",
            "missing_table")

    message = str(excinfo.value)
    for value in (SENSITIVE_EMAIL, SENSITIVE_PASSWORD):
        assert value not in message
    assert "psycopg2.errors.UndefinedTable" in message
    assert '"missing_table"' in message


def test_duckdb_open_error_is_sanitized(tmp_path, monkeypatch):
    class FakeDuckDB:
        @staticmethod
        def connect(path):
            raise RuntimeError(
                f"IO Error: Cannot open file '{path}' (permission denied). "
                f"Last record attempted: {SENSITIVE_EMAIL}")

    import duckdb as real_duckdb
    monkeypatch.setattr(real_duckdb, "connect", FakeDuckDB.connect)

    target_file = tmp_path / "sensitive.duckdb"
    connector = duckdb_target.DuckDbDestinationConnector()
    config = connector.normalize_config(
        {"type": "duckdb", "path": str(target_file),
         "create_if_missing": True}, base_dir=tmp_path)

    with pytest.raises(etl.LoadError) as excinfo:
        connector._connect(config)

    message = str(excinfo.value)
    assert SENSITIVE_EMAIL not in message
    assert "Original error:" in message
    assert "IO Error" in message
    assert str(target_file) in message          # the file path stays visible


# --------------------------------------------------------------------------- #
# Engine boundary: unexpected transform errors (progress events + message)
# --------------------------------------------------------------------------- #


def test_unexpected_transform_error_is_sanitized(monkeypatch):
    def exploding_lower(frame, columns=None):
        # pandas echoes record values in its conversion errors.
        raise ValueError(
            f"could not convert string '{SENSITIVE_EMAIL}' to numeric")

    monkeypatch.setitem(etl.TRANSFORMS, "explode_sensitive",
                        (exploding_lower, set(), etl._no_param_errors))

    frame = pd.DataFrame({"email": [SENSITIVE_EMAIL]})
    events: list[dict] = []
    with pytest.raises(etl.TransformError) as excinfo:
        etl.apply_transforms(
            frame,
            [{"step": "explode_sensitive"}],
            progress=events.append)

    message = str(excinfo.value)
    assert SENSITIVE_EMAIL not in message
    assert "Transformation 'explode_sensitive' failed at step 1" in message

    # The progress event (stored later in the interface session state) is
    # sanitized as well.
    failed_events = [event for event in events if event["status"] == "failed"]
    assert failed_events, "the failure must be emitted as a progress event"
    for event in failed_events:
        assert SENSITIVE_EMAIL not in str(event.get("error"))


# --------------------------------------------------------------------------- #
# CLI boundary: formatted unexpected errors, no raw traceback
# --------------------------------------------------------------------------- #


@pytest.fixture
def cli_log_stream(monkeypatch):
    """Capture the engine logger with a controlled handler.

    The logger is configured once per process and its console handler holds
    the stderr of whoever called setup_logging() first - a stream another
    test may have closed. Swapping in our own handler makes the capture
    hermetic (and mirrors what the console handler prints, since it uses
    the same formatter).
    """
    import io
    import logging

    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))
    monkeypatch.setattr(etl.log, "handlers", [handler])
    return stream


def test_cli_unexpected_error_has_no_sensitive_values(cli_log_stream,
                                                      monkeypatch):
    # A database-shaped unexpected error: the URL carries the password and
    # the SQLAlchemy tail carries the record values - exactly the material
    # an unhandled driver exception hands to the top-level handler.
    def failing_run(config, **kwargs):
        raise RuntimeError(
            "connection failed for postgresql://admin:"
            f"{SENSITIVE_PASSWORD}@localhost/db\n"
            "[SQL: INSERT INTO dim_clients VALUES (%(email)s, "
            "%(param)s, %(api_key)s)]\n"
            f"[parameters: {{'email': '{SENSITIVE_EMAIL}', "
            f"'param': '{SENSITIVE_PARAMETER}', "
            f"'api_key': '{SENSITIVE_API_KEY}'}}]")

    monkeypatch.setattr(etl, "run", failing_run)

    exit_code = etl.main(["run", "--config", "config.yaml"])
    output = cli_log_stream.getvalue()

    assert exit_code == 1
    for value in SENSITIVE:
        assert value not in output
    # Safe diagnostic context: exception class AND the failure site.
    assert "RuntimeError" in output
    assert "Failure site" in output
    assert "Traceback" not in output


def test_cli_etl_error_message_is_reported(cli_log_stream, monkeypatch):
    """Expected ETL errors keep their (project-built) message and exit 1."""

    def failing_run(config, **kwargs):
        raise etl.LoadError("Destination table 'dim_clients' does not exist.")

    monkeypatch.setattr(etl, "run", failing_run)

    exit_code = etl.main(["run", "--config", "config.yaml"])
    output = cli_log_stream.getvalue()

    assert exit_code == 1
    assert "ERROR: Destination table 'dim_clients' does not exist." in output


# --------------------------------------------------------------------------- #
# Streamlit boundary: error state never holds a raw exception
# --------------------------------------------------------------------------- #


def test_profiling_error_state_is_sanitized(monkeypatch):
    def failing_profile(config, **kwargs):
        # Database-shaped unexpected error (a wrapped driver exception the
        # profiling engine did not expect).
        raise RuntimeError(
            "connection failed for postgresql://admin:"
            f"{SENSITIVE_PASSWORD}@localhost/db\n"
            "[SQL: SELECT * FROM dim_clients WHERE email = %(email)s]\n"
            f"[parameters: {{'email': '{SENSITIVE_EMAIL}', "
            f"'param': '{SENSITIVE_PARAMETER}', "
            f"'api_key': '{SENSITIVE_API_KEY}'}}]")

    monkeypatch.setattr(etl, "profile_pipeline", failing_profile)

    def page_under_test():
        import app  # noqa: F401  (AppTest.from_function has no module globals)
        app.run_data_profiling("All sources")

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()

    stored = at.session_state["quality_state"]["error"]
    assert stored
    for value in SENSITIVE:
        assert value not in stored
    # Safe context stays: class name and the actionable description.
    assert "RuntimeError" in stored
    assert "connection failed" in stored
