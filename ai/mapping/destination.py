"""Destination schema extraction through the existing connectors (Phase 4.1).

The destination side of a mapping NEVER comes from a second database
inspection layer: the schema is read with the destination connector the
pipeline itself uses (``inspect_destination`` - the same read-only helper
the Pipeline Configuration page calls). Supported destinations of the
current project:

- PostgreSQL (via ``inspect_database_schemas`` / ``describe_database_table``);
- SQLite and DuckDB (via the shared SQL destination inspection);
- Parquet (via the existing file inspection; the Arrow schema is read with
  the same ``pyarrow`` dependency the connector uses - read-only).

A destination whose schema cannot be inspected (offline database, missing
table that is only created by the first load, missing Parquet file) is
reported as NOT AVAILABLE with the connector's own explanation - the
assistant then refuses to generate a mapping instead of inventing columns.

The result NEVER contains a DSN, a password or any credential: only
type, display name, schema/table/file identity and columns.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from connectors.registry import get_destination_connector

#: Destination types whose inspection yields real column metadata today.
SUPPORTED_SCHEMA_TYPES = ("postgres", "sqlite", "duckdb", "parquet")


def _columns_from_table_details(details: dict | None) -> list[dict]:
    """The ``describe_database_table`` column shape as-is (already safe)."""
    if not isinstance(details, dict):
        return []
    columns = []
    for column in details.get("columns") or []:
        if isinstance(column, dict) and column.get("name"):
            columns.append({"name": str(column["name"]),
                            "type": str(column.get("type", "")),
                            "nullable": column.get("nullable")})
    return columns


def _parquet_columns(file_path: Path) -> tuple[list[dict], str | None]:
    """Columns of a Parquet file via its Arrow schema (read-only)."""
    try:
        import pyarrow.parquet as pq  # pyarrow is an existing dependency
    except ImportError as exc:  # pragma: no cover - pyarrow is declared
        return [], f"pyarrow is unavailable: {exc}"
    try:
        schema = pq.read_schema(file_path)
    except Exception as exc:
        return [], (f"'{file_path.name}' is not a readable Parquet file: "
                    f"{exc}")
    columns = [{"name": str(field.name), "type": str(field.type),
                "nullable": bool(field.nullable)} for field in schema]
    return columns, None


def extract_destination_schema(target: dict, base_dir: Any = None,
                               expand: Any = None) -> dict[str, Any]:
    """Read-only schema of ONE configured destination (never raises).

    ``target`` is the RAW target entry from config.yaml. It is normalized
    through its connector first (exactly like a pipeline run does it:
    relative paths resolved against the configuration directory, ``${VAR}``
    expanded) and then inspected through the connector's own
    ``inspect_destination``.

    Returns a display-safe dictionary:

    - ``available`` / ``error``: whether a reliable mapping is possible;
    - ``type``, ``display_name``, ``kind``, ``schema``, ``table``,
      ``file``: the connector's own identity description;
    - ``columns``: ``[{name, type, nullable}]`` - only real, inspected
      columns, never invented ones;
    - ``primary_key``: PK column names when the engine reports them.

    Missing-table / missing-file destinations are reported as not
    available (the table is created by the first load - there is nothing
    to map onto yet).
    """
    type_name = str(target.get("type", ""))
    result: dict[str, Any] = {"type": type_name, "available": False,
                              "error": None, "columns": [],
                              "primary_key": [], "schema": None,
                              "table": None, "file": None,
                              "display_name": type_name, "kind": None}
    try:
        connector = get_destination_connector(type_name)
    except Exception as exc:
        result["error"] = f"Unknown destination type {type_name!r}: {exc}"
        return result
    result["display_name"] = getattr(connector, "display_name", type_name)

    errors = connector.validate_config(target)
    if errors:
        result["error"] = ("The destination configuration does not pass "
                           "its connector validation: " + "; ".join(errors))
        return result
    try:
        normalized = connector.normalize_config(target, base_dir=base_dir,
                                                expand=expand)
    except Exception as exc:
        result["error"] = (f"The destination could not be resolved yet "
                           f"({exc}) - the pipeline validates this again at "
                           f"run time.")
        return result

    identity = connector.describe_target(normalized)
    result.update({"display_name": identity.get("display_name", type_name),
                   "kind": identity.get("kind"),
                   "schema": identity.get("schema"),
                   "table": identity.get("table"),
                   "file": identity.get("file")})

    if type_name == "parquet":
        file_path = Path(str(normalized.get("path", "")))
        if not file_path.is_file():
            result["error"] = ("The Parquet output file does not exist yet "
                               "- it is created by the first load, so there "
                               "is no destination schema to map onto.")
            return result
        columns, error = _parquet_columns(file_path)
        if error:
            result["error"] = error
            return result
        result.update({"available": True, "columns": columns})
        return result

    # Database destinations (postgres / sqlite / duckdb) through the
    # connector's own read-only inspection.
    inspection = connector.inspect_destination(normalized)
    details = inspection.get("table_details")
    if details is None:
        result["error"] = (inspection.get("table_error")
                           or inspection.get("error")
                           or "The destination table could not be inspected "
                              "- it may not exist yet (it is created by the "
                              "first load) or the destination is "
                              "unavailable.")
        return result
    columns = _columns_from_table_details(details)
    if not columns:
        result["error"] = ("The destination table was reached but reports "
                           "no columns - a reliable mapping cannot be "
                           "generated from an unavailable schema.")
        return result
    primary_key = [str(name) for name in (details.get("primary_key") or [])
                   if name]
    result.update({"available": True, "columns": columns,
                   "primary_key": primary_key})
    return result


def destination_label(schema: dict[str, Any]) -> str:
    """One readable, secret-free line describing the inspected destination."""
    if schema.get("kind") == "database":
        parts = [str(schema.get("display_name") or schema.get("type"))]
        if schema.get("table"):
            location = f"{schema.get('schema')}.{schema['table']}" \
                if schema.get("schema") else str(schema["table"])
            parts.append(location)
        return " - ".join(parts) if len(parts) > 1 else parts[0]
    if schema.get("file"):
        return str(schema["file"])
    return str(schema.get("display_name") or schema.get("type") or
               "(unknown destination)")
