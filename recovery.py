"""Compatibility facade for :mod:`core.recovery.retry`.

The bounded-retry implementation (transient-failure classification, retry
policy, ``run_with_retries``) moved to ``core/recovery/retry.py`` in the
Phase 2 architecture refactor. This module keeps every historical import
path working - ``from recovery import run_with_retries`` still resolves to
the same objects. New code should import from ``core.recovery.retry``.
"""

from __future__ import annotations

from core.recovery.retry import (DEFAULT_BACKOFF_MULTIPLIER,
                                 DEFAULT_INITIAL_DELAY, DEFAULT_MAX_ATTEMPTS,
                                 DEFAULT_MAX_DELAY, RetryExhaustedError,
                                 RetryPolicy, _TRANSIENT_PATTERNS,
                                 _brief, is_transient_error,
                                 run_with_retries, validate_retry_config)

__all__ = ["RetryPolicy", "RetryExhaustedError", "is_transient_error",
           "run_with_retries", "validate_retry_config",
           "DEFAULT_MAX_ATTEMPTS", "DEFAULT_INITIAL_DELAY",
           "DEFAULT_BACKOFF_MULTIPLIER", "DEFAULT_MAX_DELAY"]
