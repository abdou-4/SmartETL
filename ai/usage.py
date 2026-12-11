"""AI request usage tracking (Phase 4.0).

A small, thread-safe, in-memory tracker: every AI request (success or
failure) is recorded with metadata only - provider, model, task name, token
counts, duration and status. Prompts and response content are NEVER stored
(no private dataset copies in the usage log).

Costs are deliberately not calculated: reliable per-model pricing changes
constantly and would go stale. Where token usage is reported it is shown as
token counts; cost stays "unavailable" rather than being invented.
"""

from __future__ import annotations

import threading
from collections import deque
from datetime import datetime, timezone
from typing import Any

# Keep the last N requests. This is an operations aid, not a monitoring
# dashboard - a bounded memory footprint is more valuable than full history.
MAX_RECORDS = 200


class UsageTracker:
    """Thread-safe, bounded, in-memory AI request log."""

    def __init__(self, max_records: int = MAX_RECORDS) -> None:
        self._records: deque[dict[str, Any]] = deque(maxlen=max_records)
        self._lock = threading.Lock()

    def record(self, *, provider: str, model: str | None,
               task_name: str, duration_ms: float | None,
               status: str, error_category: str | None = None,
               input_tokens: int | None = None,
               output_tokens: int | None = None,
               total_tokens: int | None = None) -> dict[str, Any]:
        """Append one request record (metadata only) and return it."""
        entry: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(
                timespec="seconds"),
            "provider": provider,
            "model": model,
            "task_name": task_name,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "total_tokens": total_tokens,
            "duration_ms": duration_ms,
            "status": status,
            "error_category": error_category,
        }
        with self._lock:
            self._records.append(entry)
        return entry

    def recent(self, limit: int = 10) -> list[dict[str, Any]]:
        """The most recent records, newest first."""
        with self._lock:
            records = list(self._records)
        return list(reversed(records))[:limit]

    def summary(self) -> dict[str, Any]:
        """Aggregate counters for the AI Settings usage section."""
        with self._lock:
            records = list(self._records)
        by_provider: dict[str, dict[str, Any]] = {}
        total_tokens = 0
        input_tokens = 0
        output_tokens = 0
        tokens_known = False
        for entry in records:
            provider_stats = by_provider.setdefault(entry["provider"], {
                "requests": 0, "success": 0, "failed": 0, "total_tokens": 0,
                "tokens_known": False})
            provider_stats["requests"] += 1
            provider_stats["success" if entry["status"] == "success"
                           else "failed"] += 1
            if entry.get("total_tokens") is not None:
                tokens_known = True
                provider_stats["tokens_known"] = True
                total_tokens += entry["total_tokens"]
                provider_stats["total_tokens"] += entry["total_tokens"]
                if entry.get("input_tokens") is not None:
                    input_tokens += entry["input_tokens"]
                if entry.get("output_tokens") is not None:
                    output_tokens += entry["output_tokens"]
        successful = sum(1 for entry in records if entry["status"] == "success")
        return {
            "total_requests": len(records),
            "successful_requests": successful,
            "failed_requests": len(records) - successful,
            "by_provider": by_provider,
            "tokens_known": tokens_known,
            "total_tokens": total_tokens if tokens_known else None,
            "input_tokens": input_tokens if tokens_known else None,
            "output_tokens": output_tokens if tokens_known else None,
            # Cost is intentionally always unavailable: inventing per-model
            # prices would fabricate charges.
            "cost": "unavailable",
        }


# Module-level singleton: one tracker per process, shared by the AI service
# and the interface.
_tracker: UsageTracker | None = None
_tracker_lock = threading.Lock()


def get_tracker() -> UsageTracker:
    """The process-wide usage tracker (created on first use)."""
    global _tracker
    with _tracker_lock:
        if _tracker is None:
            _tracker = UsageTracker()
        return _tracker


def reset_tracker() -> None:
    """Replace the singleton (used by tests to start from a clean slate)."""
    global _tracker
    with _tracker_lock:
        _tracker = UsageTracker()
