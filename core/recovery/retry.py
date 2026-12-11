"""Phase 3.4: bounded retry handling for transient execution failures.

The ETL engine talks to databases and files over connections that can fail
for reasons unrelated to the configuration: a dropped connection, a database
restart, a deadlocked transaction, a network timeout. Those errors are
TRANSIENT - rerunning the same (transactional, atomic) operation a moment
later can succeed. Configuration mistakes, invalid SQL, missing columns and
constraint violations are NOT transient: retrying them just repeats the same
failure with extra load on the database.

This module keeps that distinction in ONE place:

- :func:`is_transient_error` classifies an exception (by type and message
  patterns - never by guessing);
- :func:`run_with_retries` wraps one operation with bounded attempts,
  exponential backoff and a maximum delay limit, retrying only what
  :func:`is_transient_error` considers plausibly transient;
- :func:`validate_retry_config` checks the optional
  ``pipeline.execution.retries`` YAML section at configuration time.

Every attempt is logged (attempt number, delay, sanitized error); no DSN,
credential or data value ever reaches a log line. The module imports nothing
from ``etl`` - the dependency arrow points from the engine towards the
helpers, never back.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any, Callable

from connectors.base import ETLError
from connectors.database import sanitize_error_text

log = logging.getLogger("smartetl")

# Defaults of the optional 'pipeline.execution.retries' section. Three
# attempts with a short, capped backoff: enough to survive a blip, never
# an arbitrary retry loop.
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_INITIAL_DELAY = 1.0
DEFAULT_BACKOFF_MULTIPLIER = 2.0
DEFAULT_MAX_DELAY = 30.0

# Substrings (lowercase) that mark an error as plausibly transient: the
# connection dropped, the server restarted, a lock timed out, the pool gave
# up while another query finished. This list is deliberately conservative -
# anything not matching here is treated as NOT transient.
_TRANSIENT_PATTERNS: tuple[str, ...] = (
    "connection reset",
    "connection refused",
    "connection aborted",
    "connection closed",
    "connection timed out",
    "timed out",
    "timeout",
    "server closed the connection",
    "terminating connection",
    "could not connect",
    "broken pipe",
    "network",
    "name or service not known",          # temporary DNS resolution failure
    "temporary failure",
    "deadlock",
    "lock wait timeout",
    "database is locked",                 # SQLite concurrent access
    "database table is locked",
    "too many connections",
    "max_connections",
    "ssl connection has been closed",
    "operating system error",             # transient FS/IO hiccups on loaders
    "lost connection",
    "no route to host",
    "the database system is starting up",
    "in recovery",
)

# Substrings that mark an error as NOT transient even when a broader
# transient pattern would match above (checked first): authentication
# failures, permission problems and unknown identifiers never heal.
_NON_TRANSIENT_PATTERNS: tuple[str, ...] = (
    "access denied",
    "authentication failed",
    "password authentication failed",
    "authentication method",
    "permission denied",
    "does not exist",
    "unknown database",
    "unknown column",
    "syntax error",
    "no such table",
    "no such column",
    "duplicate column",
)


def is_transient_error(exc: BaseException) -> bool:
    """True when ``exc`` plausibly describes a temporary failure.

    Explicit engine errors about configuration or transformations are never
    transient. Constraint violations (duplicate keys, foreign keys, NOT
    NULL) are never transient. Everything else is classified by its message
    against the conservative pattern lists above; an error that matches
    nothing is treated as NOT transient (no blind retries).
    """
    if isinstance(exc, (KeyboardInterrupt, SystemExit)):
        return False
    if isinstance(exc, ETLError):
        # Engine errors are deliberate stops: invalid configuration, a
        # transformation that could not run, a refused destructive load.
        # Their text may wrap a driver message, so a wrapped transient
        # driver error keeps its chance below - but pure configuration
        # problems never retry.
        from connectors.base import ConfigError, TransformError
        if isinstance(exc, (ConfigError, TransformError)):
            return False
    from sqlalchemy.exc import (DBAPIError, OperationalError, InterfaceError,
                                ProgrammingError, IntegrityError,
                                ArgumentError)
    if isinstance(exc, (ProgrammingError, IntegrityError, ArgumentError)):
        return False                       # invalid SQL / constraint violation
    if isinstance(exc, (OperationalError, InterfaceError)):
        message = str(exc).lower()
        if any(pattern in message for pattern in _NON_TRANSIENT_PATTERNS):
            return False
        if any(pattern in message for pattern in _TRANSIENT_PATTERNS):
            return True
        # SQLAlchemy connection-establishment failures are usually transient
        # (server restarting, pool exhaustion) unless the message says
        # otherwise above.
        return isinstance(exc, InterfaceError)
    if isinstance(exc, DBAPIError):
        message = str(exc).lower()
        if any(pattern in message for pattern in _NON_TRANSIENT_PATTERNS):
            return False
        return any(pattern in message for pattern in _TRANSIENT_PATTERNS)
    if isinstance(exc, (ConnectionError, TimeoutError)):
        return True
    if isinstance(exc, ETLError):
        # Wrapped driver errors inside LoadError/ExtractError: classify by
        # the sanitized message they carry.
        message = str(exc).lower()
        if any(pattern in message for pattern in _NON_TRANSIENT_PATTERNS):
            return False
        return any(pattern in message for pattern in _TRANSIENT_PATTERNS)
    return False


@dataclass(frozen=True)
class RetryPolicy:
    """Bounded retry settings (from 'pipeline.execution.retries')."""

    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    initial_delay_seconds: float = DEFAULT_INITIAL_DELAY
    backoff_multiplier: float = DEFAULT_BACKOFF_MULTIPLIER
    max_delay_seconds: float = DEFAULT_MAX_DELAY

    @property
    def max_retries(self) -> int:
        """Number of RETRIES (attempts beyond the first one)."""
        return max(self.max_attempts - 1, 0)


class RetryExhaustedError(ETLError):
    """Every allowed attempt of a transient-failed operation failed."""


def validate_retry_config(raw: Any,
                          context: str = "pipeline.execution.retries"
                          ) -> tuple[list[str], RetryPolicy]:
    """Check the optional 'execution.retries' mapping; return (errors, policy).

    A missing or empty section yields the defaults - existing configurations
    keep their behaviour (one attempt, no retries).

    ``context`` is the configuration path used in every message. The default
    keeps the historical ``pipeline.execution.retries`` wording; a flow
    (Phase B, Multi-Flow) passes ``Flow '<name>'.execution.retries`` so the
    user knows WHICH flow's retry settings were rejected.
    """
    policy = RetryPolicy()
    if raw is None or raw == {}:
        return [], policy
    if not isinstance(raw, dict):
        return ([f"'{context}' must be a mapping with "
                 "max_attempts, initial_delay_seconds, backoff_multiplier "
                 "and max_delay_seconds."], policy)
    errors: list[str] = []
    allowed = {"max_attempts", "initial_delay_seconds", "backoff_multiplier",
               "max_delay_seconds"}
    for key in sorted(set(raw) - allowed):
        errors.append(f"'{context}': unknown option '{key}'.")

    def _number(key: str, minimum: float) -> float | None:
        value = raw.get(key)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            errors.append(
                f"'{context}.{key}' must be a number, "
                f"got {value!r}.")
            return None
        if value < minimum:
            errors.append(
                f"'{context}.{key}' must be >= {minimum}, "
                f"got {value!r}.")
            return None
        return float(value)

    def _integer(key: str, minimum: int) -> int | None:
        value = raw.get(key)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int):
            errors.append(
                f"'{context}.{key}' must be an integer, "
                f"got {value!r}.")
            return None
        if value < minimum:
            errors.append(
                f"'{context}.{key}' must be >= {minimum}, "
                f"got {value!r}.")
            return None
        return int(value)

    max_attempts = _integer("max_attempts", 1) or DEFAULT_MAX_ATTEMPTS
    initial = _number("initial_delay_seconds", 0.0)
    multiplier = _number("backoff_multiplier", 1.0)
    max_delay = _number("max_delay_seconds", 0.0)
    if not errors:
        policy = RetryPolicy(
            max_attempts=max_attempts,
            initial_delay_seconds=(initial if initial is not None
                                   else DEFAULT_INITIAL_DELAY),
            backoff_multiplier=(multiplier if multiplier is not None
                                else DEFAULT_BACKOFF_MULTIPLIER),
            max_delay_seconds=(max_delay if max_delay is not None
                               else DEFAULT_MAX_DELAY),
        )
    return errors, policy


def run_with_retries(operation: Callable[[], Any],
                     policy: RetryPolicy,
                     description: str,
                     on_retry: Callable[[int, int, str], None] | None = None,
                     sleep: Callable[[float], None] = time.sleep) -> Any:
    """Run ``operation`` with bounded retries for transient failures.

    The operation is called at most ``policy.max_attempts`` times. Between
    failed attempts the delay grows exponentially
    (``initial * multiplier ** (attempt - 1)``), capped at
    ``policy.max_delay_seconds``. Only errors that
    :func:`is_transient_error` considers plausibly transient are retried;
    anything else is re-raised immediately. When every attempt failed, a
    :class:`RetryExhaustedError` wraps the LAST error.

    ``on_retry(attempt, max_retries, error_text)`` is called after each
    failed attempt (used by the engine to count retries for the summary and
    to inform the interface). ``sleep`` is injectable for fast tests.
    """
    if policy.max_attempts < 1:
        raise ETLError("The retry policy must allow at least one attempt.")
    last_error: BaseException | None = None
    for attempt in range(1, policy.max_attempts + 1):
        try:
            return operation()
        except Exception as exc:            # noqa: BLE001 - classified below
            last_error = exc
            if not is_transient_error(exc):
                raise                       # never retried - as-is
            if attempt >= policy.max_attempts:
                # Every allowed attempt failed: the wrap makes the situation
                # explicit (and keeps the last error as __cause__).
                raise RetryExhaustedError(
                    f"{description} failed after {attempt} attempt(s): "
                    f"{_brief(str(exc))}"
                ) from exc
            delay = min(policy.initial_delay_seconds
                        * policy.backoff_multiplier ** (attempt - 1),
                        policy.max_delay_seconds)
            log.warning("%s failed (attempt %d/%d, transient): %s - retrying "
                        "in %.1f s", description, attempt, policy.max_attempts,
                        _brief(str(exc)), delay)
            if on_retry is not None:
                on_retry(attempt, policy.max_retries, _brief(str(exc)))
            sleep(delay)
    raise RetryExhaustedError(              # pragma: no cover - unreachable
        f"{description} failed: {_brief(str(last_error))}"
    ) from last_error


def _brief(message: str, limit: int = 300) -> str:
    """One-line, bounded error text for logs (never a full DSN dump)."""
    # Driver messages may contain SQL bind values and connection details.
    # Normalize before logging, forwarding to callbacks, or wrapping a retry
    # exhaustion exception; truncation alone is not a privacy boundary.
    text = " ".join(sanitize_error_text(message).split())
    if len(text) > limit:
        text = text[: limit - 1] + "…"
    return text
