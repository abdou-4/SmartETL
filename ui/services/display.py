"""Pure display/derivation helpers: configuration and flow descriptions,
event lines, transform details, connector labels. Derived from real
configuration and real execution events - nothing is invented here.
"""

from __future__ import annotations

import html as _html
import re
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
import etl  # noqa: E402  (shared engine - the interface has no second one)
from connectors import DESTINATION_CONNECTORS, SOURCE_CONNECTORS
from connectors.database import sanitize_error_text  # noqa: E402
from connectors.mysql_source import source_tables_from_query  # noqa: E402

from ui.theme import (  # noqa: F401
    STATUS_COLORS,
    STATUS_WORDS,
)

import ui.services.registry as registry  # noqa: F401

# Phase 3.1: the interface DISCOVERS the supported source and destination
# types from the connector registries instead of hardcoding them - a newly
# registered connector automatically gets its display name, its description
# and a card in the visual data flow.
SOURCE_LABELS = {type_name: connector_class.display_name
                 for type_name, connector_class in SOURCE_CONNECTORS.items()}

SOURCE_EXPLANATIONS = {type_name: connector_class.description
                       for type_name, connector_class in SOURCE_CONNECTORS.items()}

DESTINATION_LABELS = {type_name: connector_class.display_name
                      for type_name, connector_class in DESTINATION_CONNECTORS.items()}

LOAD_MODE_LABELS = {
    "append": "Append - add records, never delete",
    "refresh": "Refresh - replace the table content (transaction)",
    "upsert": "Upsert - insert new records, update existing by key",
    "overwrite": "Overwrite - replace the whole output file",
}

# Human-readable metadata per known transformation. Keys match the step names
# registered in etl.TRANSFORMS; anything else falls back to a generic entry.
TRANSFORM_HELP: dict[str, dict[str, str]] = {
    "select_columns": {
        "title": "Select columns",
        "description": "Keep only the columns required by the destination database.",
    },
    "rename": {
        "title": "Rename",
        "description": "Standardize column names so they match the destination schema.",
    },
    "trim": {
        "title": "Trim",
        "description": "Remove unnecessary spaces at the beginning and end of text values.",
    },
    "lower": {
        "title": "Lowercase",
        "description": "Convert text values to lowercase for consistent formatting.",
        "description_email": "Convert email addresses to lowercase for consistent formatting.",
    },
    "deduplicate": {
        "title": "Deduplicate",
        "description": "Remove records with repeated identifiers.",
    },
    "filter": {
        "title": "Filter",
        "description": "Keep only the rows that match the configured condition.",
    },
    "add_column": {
        "title": "Add column",
        "description": "Add a new column with the same value on every record.",
    },
}

UNKNOWN_TRANSFORM = {
    "title": None,  # replaced by the configured name
    "description": "Custom transformation configured in the YAML file; the ETL "
                   "engine applies it in its configured order.",
}

def sanitize_error(message: Any) -> str:
    """Normalize an error message before it is displayed or stored.

    Delegates to the ONE shared error normalizer of the project
    (``connectors.database.sanitize_error_text``): it removes the
    SQLAlchemy ``[SQL: ...]`` / ``[parameters: ...]`` segments (statement
    text and bind parameter values), the PostgreSQL ``DETAIL:``/
    ``CONTEXT:`` server lines that echo record values, and masks MySQL
    duplicate-entry values and the password of any connection URL. Safe
    diagnostic context (exception class, error code, description) survives;
    multi-line project error messages keep their structure.
    """
    return sanitize_error_text(message)

def parse_database_name(dsn: Any) -> str | None:
    """Database name of a SQLAlchemy URL, or None (never any credential)."""
    value = str(dsn) if dsn is not None else ""
    if "://" not in value:
        return None
    try:
        path = urlparse(value).path.strip("/")
        return path or None
    except ValueError:
        return None

def mysql_source_dsn(source: dict) -> str | None:
    """Expanded DSN of a configured MySQL source, or None if not available.

    ``describe_config`` keeps the raw YAML value (e.g. ``${MYSQL_DSN}``) under
    the ``raw_dsn`` key; the expansion needs the environment variable to be
    set (the project ``.env`` file is loaded automatically at startup).
    Returns None - never the raw placeholder and never a credential - when the
    variable is missing, so the interface can render without it.
    """
    raw = source.get("raw_dsn") or source.get("dsn")
    if not raw:
        return None
    try:
        expanded = etl._expand_env(raw, "source dsn")
    except etl.ConfigError:
        return None
    return str(expanded) if expanded else None

def etl_source_tables(query: Any) -> list[str]:
    """Table names read by a configured SELECT query (FROM / JOIN clauses).

    Phase 3.1: the parsing lives in the MySQL source connector
    (``source_tables_from_query``); this wrapper keeps the interface-facing
    name and behaviour unchanged.
    """
    return source_tables_from_query(str(query))

def csv_source_info(path: Any, separator: str = ",") -> dict:
    """Availability, schema and counts of one configured CSV file (read-only).

    Phase 3.1: this is the interface's view-model for a file source; the data
    itself comes from the registered CSV connector (metadata + preview) -
    the interface never reads files with its own second implementation.
    Never raises: a missing or unreadable file is reported in the ``error``
    key so the Connections page keeps working for the other sources.
    """
    csv_path = Path(str(path))
    connector = registry.get_source_connector("csv")
    metadata = connector.get_metadata(
        {"name": csv_path.name, "type": "csv",
         "path": str(csv_path), "separator": separator})
    info: dict[str, Any] = {
        "file_name": csv_path.name,
        "location": str(csv_path),
        "separator": separator,
        "exists": csv_path.is_file(),
        "columns": list(metadata.columns or []),
        "dtypes": list(metadata.dtypes or []),
        "record_count": metadata.record_count,
        "column_count": metadata.extra.get("column_count"),
        "preview": None,
        "error": metadata.error,
    }
    if not metadata.available:
        return info
    info["preview"] = connector.preview(
        {"name": csv_path.name, "type": "csv", "path": str(csv_path),
         "separator": separator}, limit=etl.PREVIEW_ROWS + 5)
    return info

def _columns_text(value: Any) -> str:
    """Render a YAML column option (string or list) as readable text."""
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, (list, tuple)):
        return ", ".join(str(item) for item in value)
    return str(value)

def _transform_detail(name: str, step: dict) -> str | None:
    """One short line describing the options of a known transformation."""
    if name == "select_columns":
        columns = _columns_text(step.get("columns"))
        return f"Columns kept: {columns}" if columns else None
    if name == "rename":
        mapping = step.get("mapping")
        if isinstance(mapping, dict) and mapping:
            return "; ".join(f"{old} -> {new}" for old, new in mapping.items())
        return None
    if name in {"trim", "lower"}:
        columns = _columns_text(step.get("columns"))
        return f"Columns: {columns}" if columns else None
    if name == "deduplicate":
        subset = step.get("subset")
        if subset:
            return f"Identifier(s): {_columns_text(subset)}"
        return "Compares whole rows to find duplicates."
    if name == "filter":
        column = step.get("column")
        if "in" in step and isinstance(step.get("in"), list):
            return f"{column} in [{', '.join(str(v) for v in step['in'])}]"
        if "equals" in step:
            return f"{column} = {step['equals']}"
        return None
    if name == "add_column":
        return f"New column: {step.get('name')}" if step.get("name") else None
    return None

def transform_display(step: dict) -> dict:
    """Title, beginner-friendly description and option detail for a step.

    Generated from the actual YAML configuration - the five names of the
    sample pipeline are not hardcoded anywhere in the rendering code. Unknown
    transformations keep their configured name and get a generic description.
    """
    if not isinstance(step, dict):
        step = {}
    name = step.get("step")
    if not isinstance(name, str) or not name.strip():
        return {"title": "(unnamed step)",
                "description": UNKNOWN_TRANSFORM["description"], "detail": None}

    meta = TRANSFORM_HELP.get(name, UNKNOWN_TRANSFORM)
    description = meta["description"]
    if name == "lower" and "email" in _columns_text(step.get("columns")).lower():
        description = meta.get("description_email", description)
    return {"title": meta["title"] or name, "description": description,
            "detail": _transform_detail(name, step)}

def describe_config(config: dict) -> dict:
    """Flatten the raw YAML configuration for display - never any DSN.

    Works on the raw (unexpanded) configuration, so the interface can render
    without any environment variable or database being available.
    """
    pipeline = config.get("pipeline") if isinstance(config, dict) else None
    pipeline = pipeline if isinstance(pipeline, dict) else {}

    sources = []
    for source in pipeline.get("sources") or []:
        if not isinstance(source, dict):
            continue
        entry = {"name": str(source.get("name", "(unnamed)")),
                 "type": str(source.get("type", "?"))}
        # Phase 3.1: the connector decides which of its configuration keys
        # the interface shows (never a credential, always the raw YAML).
        connector_class = SOURCE_CONNECTORS.get(entry["type"])
        if connector_class is not None:
            entry.update(connector_class().describe_for_display(source))
        sources.append(entry)

    transforms = [step for step in (pipeline.get("transforms") or [])
                  if isinstance(step, dict)]

    raw_target = pipeline.get("target")
    raw_target = raw_target if isinstance(raw_target, dict) else {}
    # Phase 3.7: the view carries EVERY configured destination ('targets'),
    # in configured order; 'target' stays the FIRST one for compatibility
    # with the existing single-destination rendering paths.
    raw_targets = [entry for entry in (pipeline.get("targets") or [])
                   if isinstance(entry, dict)]
    if not raw_targets and raw_target:
        raw_targets = [raw_target]
    targets = []
    for entry in raw_targets:
        target_view = {"name": str(entry.get("name") or f"destination_{len(targets) + 1}"),
                       "type": str(entry.get("type", "?")),
                       "table": str(entry.get("table", "(not set)")),
                       "schema": (str(entry.get("schema"))
                                  if entry.get("schema") else None),
                       "file": (str(entry.get("path"))
                                if entry.get("path") else None),
                       "mode": str(entry.get("mode") or "append"),
                       "dsn": str(entry.get("dsn", ""))}
        target_view["summary"] = describe_target_summary(entry)
        targets.append(target_view)

    target = {"type": str(raw_target.get("type", "postgres")),
              "table": str(raw_target.get("table", "(not set)")),
              "schema": (str(raw_target.get("schema"))
                         if raw_target.get("schema") else None),
              "file": (str(raw_target.get("path"))
                       if raw_target.get("path") else None),
              "mode": str(raw_target.get("mode", "append")),
              "raw_dsn": str(raw_target.get("dsn", "")),
              "allow_empty_refresh": bool(raw_target.get("allow_empty_refresh",
                                                         False))}
    target["summary"] = describe_target_summary(raw_target)
    if targets:
        # The first destination also feeds the legacy 'target' view keys, so
        # one-entry targets lists retain ALL identity and capability metadata
        # (schema/file/DSN/empty-refresh setting), not only the table label.
        first_target = raw_targets[0]
        target.update({"type": targets[0]["type"],
                       "table": targets[0]["table"],
                       "schema": targets[0]["schema"],
                       "file": targets[0]["file"],
                       "mode": targets[0]["mode"],
                       "raw_dsn": str(first_target.get("dsn", "")),
                       "allow_empty_refresh": bool(first_target.get(
                           "allow_empty_refresh", False)),
                       "summary": targets[0]["summary"]})

    execution = pipeline.get("execution") or {}
    batch_config = (execution.get("batch") or {}) if isinstance(execution, dict) else {}
    return {"name": str(pipeline.get("name", "(unnamed)")),
            "sources": sources, "transforms": transforms, "target": target,
            "targets": targets,
            "batch_enabled": bool(batch_config.get("enabled", False))}

# Format of the optional column mapping written in the configuration form:
#   id:client_id, nom:nom_complet
_MAPPING_PATTERN = re.compile(r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s*:\s*"
                              r"([A-Za-z_][A-Za-z0-9_]*)\s*$")

def parse_column_mapping_text(value: Any) -> tuple[dict | None, str | None]:
    """Parse the ``source:target, ...`` text of a column-mapping field.

    Returns ``(mapping, None)`` on success, ``(None, error)`` on a malformed
    entry. Empty text means "no mapping" (``None``).
    """
    text_value = str(value or "").strip()
    if not text_value:
        return None, None
    mapping: dict[str, str] = {}
    for chunk in text_value.split(","):
        match = _MAPPING_PATTERN.match(chunk)
        if not match:
            return None, (
                "Column mapping format is 'source:destination', comma "
                f"separated - got {chunk.strip()!r}.")
        mapping[match.group(1)] = match.group(2)
    return mapping, None

def format_column_mapping(mapping: Any) -> str:
    """The configured column mapping as form text (``id:client_id, ...``)."""
    if not isinstance(mapping, dict) or not mapping:
        return ""
    return ", ".join(f"{source}:{target_value}"
                     for source, target_value in mapping.items())

def _env_var_name(value: Any) -> str:
    """The variable name of a ``${NAME}`` reference (or the raw text)."""
    match = re.fullmatch(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}",
                         str(value or "").strip())
    return match.group(1) if match else str(value or "").strip()

def format_column_list(value: Any) -> str:
    """A configured column list as form text (``col1, col2``)."""
    if isinstance(value, str):
        return value
    if isinstance(value, (list, tuple)):
        return ", ".join(str(item) for item in value)
    return ""

def parse_column_list_text(value: Any) -> tuple[list | None, str | None]:
    """Parse the ``col1, col2`` text of a column-list field (e.g. upsert keys).

    Returns ``(columns, None)`` on success (plain, non-empty names) or
    ``(None, error)`` on a malformed entry. Empty text means "not set".
    """
    text_value = str(value or "").strip()
    if not text_value:
        return None, None
    columns = [chunk.strip() for chunk in text_value.split(",")]
    if not all(columns) or not all(re.fullmatch(r"[^,]+", column)
                                   for column in columns):
        return None, ("Column list format is comma separated names, e.g. "
                      "'client_id' or 'region, client_id'.")
    return columns, None

def describe_target_summary(raw_target: dict | None) -> str:
    """One readable line for a (raw) target configuration - never a secret.

    Examples: ``smartetl_target → analytics → customers`` (PostgreSQL, the
    database name parsed from the DSN), ``warehouse.db → customers``
    (SQLite), ``warehouse.duckdb → analytics.customers`` (DuckDB),
    ``outputs/customers.parquet`` (Parquet).
    """
    target = raw_target or {}
    type_name = str(target.get("type", ""))
    connector_class = DESTINATION_CONNECTORS.get(type_name)
    if connector_class is None:
        return "(unknown destination)"
    table = str(target.get("table", "") or "")
    schema = str(target.get("schema", "") or "")
    path = str(target.get("path", "") or "")
    dsn_ref = str(target.get("dsn", "") or "")
    location = Path(path).name if path else ""

    if type_name == "parquet":
        return path or "(no output file configured)"
    if type_name == "sqlite":
        return f"{location or '?'} → {table or '?'}"
    if type_name == "duckdb":
        return f"{location or '?'} → {schema or 'main'}.{table or '?'}"
    if type_name == "postgres":
        database = None
        if dsn_ref:
            try:
                expanded = etl._expand_env(dsn_ref, "destination dsn")
                database = parse_database_name(expanded)
            except etl.ConfigError:
                database = None
        left = database or _env_var_name(dsn_ref) or "?"
        parts = [left]
        if schema and table:
            parts += [schema, table]
        elif table:
            parts.append(table)
        return " → ".join(parts)
    return type_name

def proposed_target_changes(old_target: dict | None,
                            new_target: dict | None) -> list[str]:
    """Human-readable diff lines between the saved and the proposed target."""
    old_target = old_target or {}
    new_target = new_target or {}
    lines: list[str] = []
    for key in sorted(set(old_target) | set(new_target)):
        old_value = old_target.get(key, "(absent)")
        new_value = new_target.get(key, "(absent)")
        if old_value != new_value:
            lines.append(f"{key}: {old_value} → {new_value}")
    if not lines:
        lines.append("no changes - the proposed destination equals the "
                     "saved one")
    return lines

def describe_event(event: dict) -> str:
    """Human-readable label of one pipeline event (used for failures too)."""
    stage = event.get("stage")
    if stage == "validate":
        return "Configuration validation"
    if stage == "extract":
        return f"Extraction from {event.get('source')} ({event.get('source_type')})"
    if stage == "combine":
        return "Combining the extracted sources"
    if stage == "transform":
        return f"Transform step {event.get('index')} ({event.get('name')})"
    if stage == "load":
        mode = event.get("mode")
        suffix = f", {mode} mode" if mode else ""
        destination_type = event.get("destination_type")
        if destination_type:
            destination_label = DESTINATION_LABELS.get(destination_type,
                                                       str(destination_type))
        else:
            # Events emitted before Phase 3.1 (or hand-built ones) carry no
            # connector type: fall back to the project's default destination.
            destination_label = next(iter(DESTINATION_CONNECTORS.values())).display_name
        # Phase 3.3: a load can target a file (Parquet) instead of a table.
        target_label = (f"output '{event.get('file')}'"
                        if event.get("file")
                        else f"table '{event.get('table', '?')}'")
        # Phase 3.7: fan-out events name the destination they belong to.
        name_suffix = (f" (destination '{event.get('destination')}')"
                       if event.get("destination") else "")
        return (f"Loading into {destination_label} {target_label}{suffix}"
                f"{name_suffix}")
    if stage == "pipeline" and event.get("overall_status"):
        overall = event["overall_status"]
        if overall == "partial_failure":
            return "Destination fan-out (some destinations failed)"
        if overall == "failed":
            return "Destination fan-out (all destinations failed)"
        return "Destination fan-out"
    return str(stage)

def event_line(event: dict) -> str:
    """One colored log line for the live execution status box (text only)."""
    raw_status = event.get("status")
    status = raw_status if isinstance(raw_status, str) else None
    status_key = status or ""
    word = STATUS_WORDS.get(status_key, status_key.upper() if status_key else "INFO")
    color = STATUS_COLORS.get(status_key, "#5B6472")
    stage = event.get("stage")

    if stage == "validate":
        text = {"running": "Validating the configuration...",
                "success": "Configuration is valid.",
                "failed": "Configuration validation failed."}.get(
                    status, f"Configuration validation: {status}")
    elif stage == "extract":
        label = f"{event.get('source')} ({event.get('source_type')})"
        text = {"running": f"Extracting from {label}...",
                "success": f"Extracted {event.get('records')} record(s) from {label}.",
                "failed": f"Extraction from {label} failed."}.get(
                    status, f"Extraction from {label}: {status}")
    elif stage == "combine":
        text = {"running": "Combining the extracted sources...",
                "success": f"Combined {event.get('records')} record(s).",
                "failed": "Combining the sources failed."}.get(
                    status, f"Combining sources: {status}")
    elif stage == "transform":
        remaining = f" - {event.get('records')} record(s) remaining."
        text = {"running": f"Running transform {event.get('index')}: "
                           f"{event.get('name')}...",
                "success": f"Transform {event.get('index')} "
                           f"({event.get('name')}) applied{remaining}",
                "failed": f"Transform {event.get('index')} "
                          f"({event.get('name')}) failed."}.get(
                              status, f"Transform {event.get('index')}: {status}")
    elif stage == "load":
        table = event.get("table", "?")
        mode = event.get("mode")
        mode_text = f" [{mode}]" if mode else ""
        # Phase 3.7: fan-out events carry their destination name.
        where = f"into '{table}'{mode_text}"
        if event.get("destination"):
            where += f" (destination '{event.get('destination')}')"
        if status == "running":
            text = f"Loading records {where}..."
        elif status == "success":
            if event.get("committed") is not None:
                text = (f"Refresh committed: {event.get('deleted')} record(s) "
                        f"deleted, {event.get('inserted')} inserted "
                        f"{where}.")
            else:
                text = (f"Loaded {event.get('records')} record(s) {where}.")
        elif status == "failed":
            text = f"Loading {where} failed."
            if event.get("rolled_back"):
                text += " Transaction rolled back - this destination's " \
                        "previous data is intact."
        else:
            text = f"Loading {where}: {status}"
    elif stage == "pipeline":
        duration = event.get("duration") or 0.0
        overall = event.get("overall_status")
        if overall == "partial_failure":
            text = (f"Pipeline finished with a PARTIAL FAILURE in "
                    f"{duration:.3f} s: some destinations failed, the "
                    f"successful ones remain committed.")
        elif overall == "failed":
            text = (f"Pipeline finished FAILED in {duration:.3f} s: every "
                    f"destination failed (nothing new was written).")
        else:
            text = f"Pipeline finished successfully in {duration:.3f} s."
    else:
        text = describe_event(event)

    # Event payload values originate in configuration/connectors. Escape the
    # completed message at the final HTML boundary, and take CSS colors only
    # from the static status palette above.
    return (f'<span style="color:{color};font-weight:600;">'
            f'{_html.escape(str(word))}</span> '
            f'<span style="color:#B8C2D0;">{_html.escape(str(text))}</span>')

def raw_flows_of(raw_config: dict) -> list[dict]:
    """The configured flow entries of the RAW configuration (Phase B form)."""
    pipeline = raw_config.get("pipeline") if isinstance(raw_config, dict) \
        else None
    flows = pipeline.get("flows") if isinstance(pipeline, dict) else None
    if not isinstance(flows, list):
        return []
    return [flow for flow in flows if isinstance(flow, dict)]

def is_multi_flow(raw_config: dict) -> bool:
    """True when the configuration uses the explicit 'pipeline.flows' form.

    A legacy pipeline normalizes to ONE IMPLICIT flow inside the engine -
    the interface keeps rendering and running it exactly as before.
    """
    flows = raw_flows_of(raw_config)
    return bool(flows) and not flows[0].get("implicit")

def configured_flow_names(raw_config: dict) -> list[str]:
    """Flow names in configured order (a legacy pipeline: its own name)."""
    if is_multi_flow(raw_config):
        return [str(flow.get("name", f"flow_{index + 1}"))
                for index, flow in enumerate(raw_flows_of(raw_config))]
    pipeline = raw_config.get("pipeline") or {}
    return [str(pipeline.get("name", "(unnamed)"))]

def flow_raw_sections(raw_config: dict, flow_name: str | None) -> dict:
    """The RAW YAML sections of ONE flow (for connector-internal use only).

    The returned mapping has the same shape as a raw configuration
    (``{"pipeline": {...}}``), so the raw-source lookups of the explorers
    and the engine helpers work unchanged. Never rendered directly: it can
    contain ``${VAR}`` placeholders (never real credentials - the YAML
    stores variable NAMES, and the values stay in .env).
    """
    if not is_multi_flow(raw_config):
        return raw_config
    for flow in raw_flows_of(raw_config):
        if str(flow.get("name", "")) == str(flow_name or ""):
            pipeline = {"name": str((raw_config.get("pipeline") or {})
                                    .get("name", "(unnamed)"))}
            for key in ("sources", "transforms", "target", "targets",
                        "execution", "quality"):
                if flow.get(key) is not None:
                    pipeline[key] = flow[key]
            return {"pipeline": pipeline}
    raise ValueError(f"Unknown flow {flow_name!r}")

def describe_flow(raw_config: dict, flow_name: str | None) -> dict:
    """The display-ready view (describe_config) of ONE flow.

    Reuses the ONE existing view builder - a flow is rendered exactly like
    a legacy pipeline would be, so every existing rendering helper keeps
    working per flow. For a legacy configuration this is describe_config
    of the whole configuration (the implicit flow).
    """
    return describe_config(flow_raw_sections(raw_config, flow_name))

def destructive_flow_targets(raw_config: dict,
                             flow_names: list[str]) -> list[dict]:
    """(flow, destination) pairs whose configured mode is refresh/overwrite.

    Used to scope the destructive confirmations: a confirmation is shown
    for exactly the flows the user is about to run - running one flow
    never asks for (or alters) a confirmation of another flow.
    """
    pairs: list[dict] = []
    for flow_name in flow_names:
        view = describe_flow(raw_config, flow_name)
        for target in (view.get("targets") or [view.get("target", {})]):
            mode = str(target.get("mode", "append"))
            if mode in {"refresh", "overwrite"}:
                pairs.append({"flow": flow_name,
                              "destination": str(target.get("name")
                                                 or target.get("table",
                                                               "destination")),
                              "mode": mode,
                              "subject": (target.get("summary")
                                          or target.get("table")
                                          or target.get("file")
                                          or "destination")})
    return pairs

def _quality_rules_count(raw_config: dict) -> int:
    """Number of configured project-level quality rules (display only)."""
    quality = (raw_config.get("pipeline") or {}).get("quality")
    if not isinstance(quality, dict):
        return 0
    checks = quality.get("checks")
    return len(checks) if isinstance(checks, list) else 0
