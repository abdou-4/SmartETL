"""Phase 3.4 tests: bounded retry handling for transient failures.

The tests cover the transient-error classification, the bounded retry loop
with exponential backoff and its cap, the retry limit, the fact that
non-transient errors are NEVER retried, and the YAML validation of the
optional 'pipeline.execution.retries' section.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

import pytest
from sqlalchemy.exc import InterfaceError, IntegrityError, OperationalError, \
    ProgrammingError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from recovery import (RetryExhaustedError, RetryPolicy, is_transient_error,
                      run_with_retries, validate_retry_config)
from connectors.base import ConfigError, LoadError, TransformError


# --------------------------------------------------------------------------- #
# Classification
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("message", [
    "server closed the connection unexpectedly",
    "connection reset by peer",
    "MySQL server has gone away (timeout)",
    "deadlock detected",
    "database is locked",
    "too many connections",
    "connection refused",
    "lost connection to MySQL server during query",
])
def test_driver_connection_failures_are_transient(message):
    assert is_transient_error(OperationalError("statement", {}, Exception(message)))


@pytest.mark.parametrize("message", [
    "password authentication failed for user 'etl'",
    "Access denied for user",
    "relation 'missing_table' does not exist",
    "syntax error at or near 'SELEC'",
    "duplicate key value violates unique constraint",
])
def test_configuration_and_data_errors_are_not_transient(message):
    assert not is_transient_error(
        OperationalError("statement", {}, Exception(message)))


def test_engine_error_classes_are_not_transient():
    assert not is_transient_error(ConfigError("bad configuration"))
    assert not is_transient_error(TransformError("bad transform"))
    assert not is_transient_error(IntegrityError("stmt", {}, Exception("dup")))
    assert not is_transient_error(ProgrammingError("stmt", {}, Exception("x")))


def test_interface_errors_are_transient_by_default():
    # Connection establishment failures (server restarting, pool exhaustion)
    # are the canonical transient case.
    assert is_transient_error(
        InterfaceError("statement", {}, Exception("connection failed")))


def test_plain_connection_errors_are_transient():
    import socket
    assert is_transient_error(ConnectionError("connection refused"))
    assert is_transient_error(TimeoutError("timed out"))
    assert not is_transient_error(socket.gaierror(8, "bogus"))


def test_wrapped_load_errors_are_classified_by_their_message():
    transient = LoadError("Could not load: connection reset by peer")
    assert is_transient_error(transient)
    permanent = LoadError("Upsert refused: duplicate key violates constraint")
    assert not is_transient_error(permanent)


def test_keyboard_interrupt_is_never_transient():
    assert not is_transient_error(KeyboardInterrupt())


# --------------------------------------------------------------------------- #
# The bounded retry loop
# --------------------------------------------------------------------------- #


def test_transient_failure_is_retried_and_succeeds():
    attempts = {"count": 0}

    def flaky():
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise OperationalError("stmt", {}, Exception("connection reset"))
        return "ok"

    sleeps: list[float] = []
    result = run_with_retries(flaky, RetryPolicy(max_attempts=3,
                                                 initial_delay_seconds=0.5,
                                                 backoff_multiplier=2.0),
                              "flaky operation", sleep=sleeps.append)
    assert result == "ok"
    assert attempts["count"] == 3
    assert sleeps == [0.5, 1.0]           # exponential backoff


def test_backoff_is_capped_at_the_maximum_delay():
    sleeps: list[float] = []
    attempts = {"count": 0}

    def flaky():
        attempts["count"] += 1
        raise OperationalError("stmt", {}, Exception("connection reset"))

    with pytest.raises(RetryExhaustedError):
        run_with_retries(flaky, RetryPolicy(max_attempts=4,
                                            initial_delay_seconds=10,
                                            backoff_multiplier=2,
                                            max_delay_seconds=12),
                         "flaky", sleep=sleeps.append)
    assert sleeps == [10.0, 12.0, 12.0]   # capped at max_delay_seconds
    assert attempts["count"] == 4


def test_retry_limit_reached_wraps_the_last_error():
    def always_fails():
        raise OperationalError("stmt", {}, Exception("connection refused"))

    with pytest.raises(RetryExhaustedError, match="after 2 attempt") as info:
        run_with_retries(always_fails, RetryPolicy(max_attempts=2,
                                                   initial_delay_seconds=0),
                         "always failing", sleep=lambda _s: None)
    assert isinstance(info.value.__cause__, OperationalError)


def test_non_transient_failure_is_not_retried():
    attempts = {"count": 0}

    def broken():
        attempts["count"] += 1
        raise ConfigError("invalid configuration")

    with pytest.raises(ConfigError):
        run_with_retries(broken, RetryPolicy(max_attempts=5,
                                             initial_delay_seconds=0),
                         "broken", sleep=lambda _s: None)
    assert attempts["count"] == 1         # exactly one attempt, no loop


def test_on_retry_callback_receives_the_attempt_number():
    seen: list[tuple[int, int]] = []

    def flaky():
        raise OperationalError("stmt", {}, Exception("connection reset"))

    with pytest.raises(RetryExhaustedError):
        run_with_retries(flaky, RetryPolicy(max_attempts=3,
                                            initial_delay_seconds=0),
                         "flaky", on_retry=lambda attempt, retries, _e:
                         seen.append((attempt, retries)),
                         sleep=lambda _s: None)
    assert seen == [(1, 2), (2, 2)]


def test_zero_retries_policy_runs_once():
    attempts = {"count": 0}

    def fails():
        attempts["count"] += 1
        raise OperationalError("stmt", {}, Exception("connection reset"))

    with pytest.raises(RetryExhaustedError):
        run_with_retries(fails, RetryPolicy(max_attempts=1,
                                            initial_delay_seconds=0),
                         "once", sleep=lambda _s: None)
    assert attempts["count"] == 1


# --------------------------------------------------------------------------- #
# YAML validation of 'pipeline.execution.retries'
# --------------------------------------------------------------------------- #


def test_missing_retry_section_yields_the_defaults():
    errors, policy = validate_retry_config(None)
    assert errors == []
    assert policy.max_attempts == 3
    assert policy.initial_delay_seconds == 1.0
    assert policy.backoff_multiplier == 2.0
    assert policy.max_delay_seconds == 30.0


def test_retry_section_validation_errors():
    errors, _policy = validate_retry_config({
        "max_attempts": 0,
        "initial_delay_seconds": -1,
        "backoff_multiplier": 0.5,
        "unknown_key": 1,
        "max_delay_seconds": "later",
    })
    assert any("max_attempts" in error and ">= 1" in error for error in errors)
    assert any("initial_delay_seconds" in error and ">= 0" in error
               for error in errors)
    assert any("backoff_multiplier" in error and ">= 1" in error
               for error in errors)
    assert any("unknown option 'unknown_key'" in error for error in errors)
    assert any("max_delay_seconds" in error and "must be a number" in error
               for error in errors)


def test_valid_retry_section_is_accepted():
    errors, policy = validate_retry_config({
        "max_attempts": 5,
        "initial_delay_seconds": 0.5,
        "backoff_multiplier": 3,
        "max_delay_seconds": 60,
    })
    assert errors == []
    assert policy == RetryPolicy(max_attempts=5, initial_delay_seconds=0.5,
                                 backoff_multiplier=3.0, max_delay_seconds=60.0)


def test_engine_validate_config_rejects_a_bad_execution_section(tmp_path):
    config_file = tmp_path / "config.yaml"
    config_file.write_text(
        "pipeline:\n"
        "  name: 'p'\n"
        "  sources:\n"
        "    - name: 's'\n"
        "      type: 'csv'\n"
        "      path: 'data.csv'\n"
        "  target:\n"
        "    type: 'postgres'\n"
        "    dsn: '${POSTGRES_DSN}'\n"
        "    table: 't'\n"
        "  execution:\n"
        "    batch:\n"
        "      enabled: true\n"
        "      size: 0\n"
        "    unknown_key: 1\n",
        encoding="utf-8")
    with pytest.raises(etl.ConfigError) as info:
        etl.validate_config(etl.load_config(config_file), config_file)
    message = str(info.value)
    assert "batch.size' must be a positive integer" in message
    assert "unknown option 'unknown_key'" in message


def test_engine_validate_config_accepts_a_valid_execution_section(tmp_path):
    config_file = tmp_path / "config.yaml"
    config_file.write_text(
        "pipeline:\n"
        "  name: 'p'\n"
        "  sources:\n"
        "    - name: 's'\n"
        "      type: 'csv'\n"
        "      path: 'data.csv'\n"
        "  target:\n"
        "    type: 'postgres'\n"
        "    dsn: '${POSTGRES_DSN}'\n"
        "    table: 't'\n"
        "  execution:\n"
        "    batch:\n"
        "      enabled: true\n"
        "      size: 5000\n"
        "    retries:\n"
        "      max_attempts: 4\n"
        "      initial_delay_seconds: 2\n"
        "      backoff_multiplier: 3\n"
        "      max_delay_seconds: 45\n"
        "    state_path: state/custom-watermarks.json\n",
        encoding="utf-8")
    config = etl.validate_config(etl.load_config(config_file), config_file)
    execution = config["pipeline"]["execution"]
    assert execution["batch"] == {"enabled": True, "size": 5000}
    assert execution["retries"].max_attempts == 4
    # The relative state path resolves against the configuration directory:
    assert execution["state_path"] == \
        str(tmp_path / "state" / "custom-watermarks.json")


def test_retry_logs_and_callback_hide_sql_parameters(caplog):
    attempts = {"count": 0}
    callback_errors = []
    sensitive_email = "retry.private@example.test"

    def flaky_database_operation():
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise OperationalError(
                "INSERT INTO clients (email) VALUES (:email)",
                {"email": sensitive_email},
                Exception("connection reset by peer"),
            )
        return "ok"

    with caplog.at_level(logging.WARNING, logger="smartetl"):
        result = run_with_retries(
            flaky_database_operation,
            RetryPolicy(max_attempts=2, initial_delay_seconds=0),
            "database insert",
            on_retry=lambda _attempt, _maximum, message: callback_errors.append(message),
            sleep=lambda _seconds: None,
        )

    assert result == "ok"
    assert len(callback_errors) == 1
    assert sensitive_email not in callback_errors[0]
    assert sensitive_email not in caplog.text
    assert "retrying" in caplog.text
