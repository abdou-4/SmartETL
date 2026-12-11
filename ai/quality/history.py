"""Recommendation-decision history of the AI Data Quality Assistant (4.3).

A deliberately SMALL record of what the user decided (PART 7 of the
phase): finding identifier, AI provider, model, analysis timestamp,
recommendation, decision and decision timestamp. Written as one JSON
object per line into ``reports/ai_quality_history.jsonl`` next to the
configuration file.

Privacy rules:

- only identifiers and decisions are stored: rule names, column names,
  action types, transformation names - NEVER a record value, a count
  snapshot beyond the finding identifier, a prompt, a response or any
  credential;
- the history is best-effort: a write failure is reported to the caller
  and NEVER breaks the interface or the analysis.
"""

from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

HISTORY_FILE_NAME = "ai_quality_history.jsonl"

# An e-mail embedded inside free text (the mapping redaction only matches
# a value that IS an e-mail; history descriptions may quote one).
_EMBEDDED_EMAIL_PATTERN = re.compile(r"[A-Za-z0-9._%+\-]+@([A-Za-z0-9.\-]+)")


def default_history_path(config_path: str | Path) -> Path:
    """``reports/`` next to the configuration file (created on demand)."""
    return Path(config_path).resolve().parent / "reports" / HISTORY_FILE_NAME


def utc_now_iso() -> str:
    """The current UTC timestamp in the history format (display-safe)."""
    return _now_iso()


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_entry(*, finding_id: str, rule_name: str, column: str | None,
               stage: str | None, provider: str | None, model: str | None,
               analysis_timestamp: str, action_type: str,
               recommendation: str, transformation: str | None = None,
               rule_name_proposed: str | None = None,
               priority: str | None = None,
               decision: str | None = None) -> dict[str, Any]:
    """One privacy-safe history record (identifiers only, no values).

    The model's free-text recommendation is truncated AND scrubbed: the
    shared redaction pass plus an embedded-value pass (an e-mail quoted
    INSIDE a sentence keeps only its domain, URL/DSN-like tokens and long
    digit runs are masked) - a safety net so a record value quoted inside
    a description can never reach the history file.
    """
    from ai.mapping import request as mapping_request  # local: no cycle

    text = _EMBEDDED_EMAIL_PATTERN.sub(
        lambda match: "***@" + match.group(1), str(recommendation)[:300])
    text = mapping_request.redact_sample(text, str(column or ""))
    return {
        "recorded_at": _now_iso(),
        "finding_id": str(finding_id),
        "rule_name": str(rule_name),
        "column": column,
        "stage": stage,
        "provider": provider,
        "model": model,
        "analysis_timestamp": analysis_timestamp,
        "action_type": str(action_type),
        "recommendation": mapping_request.redact_sample(text,
                                                        str(column or "")),
        "transformation": transformation,
        "proposed_rule_type": rule_name_proposed,
        "priority": priority,
        "decision": decision,
        "decision_timestamp": _now_iso() if decision else None,
    }


def append_entries(path: str | Path, entries: list[dict]) -> str | None:
    """Append history records as JSONL (atomic per batch).

    Returns the file path on success, ``None`` on any failure (the caller
    decides whether to mention it - history must never break the page).
    """
    if not entries:
        return None
    try:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        lines = "".join(json.dumps(entry, sort_keys=True, default=str) + "\n"
                        for entry in entries)
        # Append through a temporary file is unnecessary for a log file;
        # a plain append keeps concurrent lines intact on POSIX.
        handle = os.open(str(target), os.O_WRONLY | os.O_CREAT | os.O_APPEND,
                         0o644)
        try:
            os.write(handle, lines.encode("utf-8"))
            os.fsync(handle)
        finally:
            os.close(handle)
        return str(target)
    except OSError:
        return None


def read_entries(path: str | Path, limit: int = 50) -> list[dict]:
    """The most recent history records, newest first (display-safe)."""
    try:
        target = Path(path)
        if not target.exists():
            return []
        records: list[dict] = []
        for line in target.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except ValueError:
                continue
            if isinstance(record, dict):
                records.append(record)
        return list(reversed(records))[:limit]
    except OSError:
        return []


__all__ = ["HISTORY_FILE_NAME", "default_history_path", "make_entry",
           "append_entries", "read_entries", "utc_now_iso"]
