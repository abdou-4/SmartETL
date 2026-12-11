"""Phase 3.4: shared Upsert helpers for the SQLAlchemy-based destinations.

Upsert means: insert records whose key does not exist yet, update the
existing records whose key does. The three tabular destinations (PostgreSQL,
SQLite, DuckDB) implement it with their native ``ON CONFLICT`` support; this
module holds the parts they all share:

- :func:`normalize_key_columns`  - validation of ``target.key_columns``;
- :func:`unique_key_sets`        - the primary-key / unique-constraint
  column sets of a reflected table;
- :func:`require_unique_keys`    - the check that the configured key columns
  correspond to a real destination unique constraint (an upsert on
  arbitrary non-unique columns is refused, never guessed);
- :func:`dedupe_by_policy`       - the configurable duplicate-key policy for
  duplicate keys INSIDE the incoming dataset (``reject`` or ``last``);
- :func:`count_existing_keys`    - the honest inserted/updated split (rows
  whose key already exists are updates, the others are inserts).

Everything here works on plain SQLAlchemy Core structures, so PostgreSQL and
SQLite share one implementation. The DuckDB connector (native API, no
SQLAlchemy) reuses :func:`normalize_key_columns` / :func:`dedupe_by_policy`
and implements its own constraint check against ``information_schema``.
"""

from __future__ import annotations

from typing import Any, Iterable, Sequence

import pandas as pd
from sqlalchemy import Table, and_, func, or_, select as sa_select
from sqlalchemy.engine import Connection

from connectors.base import ConfigError, LoadError
from connectors.database import is_plain_identifier, sanitize_connection_error

# Safety valve for the existing-key queries: keys are checked in chunks so a
# huge batch never builds one enormous SQL statement.
_KEY_CHUNK = 300


def normalize_key_columns(value: Any, label: str = "'target.key_columns'",
                          required: bool = True) -> list[str]:
    """Validate a configured key-column list; return it as ``list[str]``.

    Raises (instead of returning messages) because this runs at LOAD time -
    configuration problems were already reported by ``validate_config``.
    """
    if value is None:
        if required:
            raise ConfigError(
                f"{label} is required for Upsert mode: list the destination "
                f"column(s) that identify a record, e.g. "
                f"'key_columns: [client_id]'. Nothing was written.")
        return []
    if isinstance(value, str):
        columns = [value]
    elif isinstance(value, list) and all(isinstance(item, str)
                                         and item.strip()
                                         for item in value):
        columns = list(value)
    else:
        raise ConfigError(
            f"{label} must be a column name or a list of column names, "
            f"got {value!r}. Nothing was written.")
    if required and not columns:
        raise ConfigError(
            f"{label} must contain at least one column for Upsert mode. "
            f"Nothing was written.")
    for column in columns:
        if not is_plain_identifier(column):
            raise ConfigError(
                f"{label} entries must be plain identifiers (letters, "
                f"digits, underscores), got {column!r}. Nothing was written.")
    if len(set(columns)) != len(columns):
        raise ConfigError(
            f"{label} contains duplicate column names: "
            f"{', '.join(columns)}. Nothing was written.")
    return columns


def unique_key_sets(table: Table, connection: Connection) -> list[frozenset[str]]:
    """Column sets protected by a PRIMARY KEY or UNIQUE constraint/index."""
    inspector = sa_inspect_from(connection)
    schema = table.schema
    name = table.name
    key_sets: list[frozenset[str]] = []
    try:
        pk = inspector.get_pk_constraint(name, schema=schema) or {}
        constrained = pk.get("constrained_columns") or []
        if constrained:
            key_sets.append(frozenset(str(column)
                                      for column in constrained))
        for constraint in inspector.get_unique_constraints(name,
                                                           schema=schema):
            columns = constraint.get("column_names") or []
            if columns:
                key_sets.append(frozenset(str(column) for column in columns))
        for index in inspector.get_indexes(name, schema=schema):
            if index.get("unique") and index.get("column_names"):
                key_sets.append(frozenset(str(column) for column in
                                          index["column_names"]))
    except Exception as exc:                 # unsupported backend introspection
        raise LoadError(
            f"Could not verify the unique constraints of table "
            f"'{table.name}': {sanitize_connection_error(str(exc))}") from exc
    return key_sets


def sa_inspect_from(connection: Connection):
    """SQLAlchemy inspector bound to an open connection."""
    from sqlalchemy import inspect
    return inspect(connection)


def require_unique_keys(table: Table, connection: Connection,
                        key_columns: Sequence[str], label: str) -> None:
    """Refuse an upsert on columns that no unique constraint protects.

    ``ON CONFLICT (cols) DO UPDATE`` only fires when a PRIMARY KEY or UNIQUE
    constraint covers exactly the given columns - without it the statement
    fails anyway; the explicit check turns that into an actionable message
    instead of a driver error. Column ORDER does not matter (the sets must
    match); a strict subset or superset does not match.
    """
    wanted = frozenset(str(column) for column in key_columns)
    available = unique_key_sets(table, connection)
    for candidate in available:
        if candidate == wanted:
            return
    rendered = (", ".join("(" + ", ".join(sorted(candidate)) + ")"
                          for candidate in available)) or "none"
    raise LoadError(
        f"Upsert refused for {label}: the key column(s) "
        f"({', '.join(key_columns)}) do not match any PRIMARY KEY or UNIQUE "
        f"constraint of the destination table. Unique constraints found: "
        f"{rendered}. Add a primary key / unique constraint on exactly "
        f"{', '.join(key_columns)} first - Upsert never assumes that "
        f"arbitrary non-unique columns are valid keys. Nothing was written.")


def frame_key_tuples(frame: pd.DataFrame,
                     key_columns: Sequence[str]) -> list[tuple]:
    """Native (hashable) key values of every row, in row order."""
    keys: list[tuple] = []
    for row in frame[key_columns].itertuples(index=False, name=None):
        keys.append(tuple(value.item() if hasattr(value, "item")
                          and not isinstance(value, str) else value
                          for value in row))
    return keys


def dedupe_by_policy(frame: pd.DataFrame, key_columns: Sequence[str],
                     policy: str, label: str) -> pd.DataFrame:
    """Apply the configured duplicate-key policy to the incoming dataset.

    ``reject`` (the default) refuses duplicates with an actionable error
    that shows the conflicting keys - the engine never silently picks one of
    several different records. ``last`` keeps the LAST occurrence
    deterministically (the record nearest the end of the dataset wins; in
    batch mode a later batch wins over an earlier one).
    """
    if frame.empty or not key_columns:
        return frame
    duplicated = frame.duplicated(subset=list(key_columns), keep=False)
    if not duplicated.any():
        return frame
    if policy == "last":
        return frame.drop_duplicates(subset=list(key_columns),
                                     keep="last").reset_index(drop=True)
    if policy == "reject":
        conflicting = frame.loc[duplicated, list(key_columns)]
        examples = [", ".join(str(value) for value in row)
                    for row in conflicting.head(5).itertuples(index=False,
                                                              name=None)]
        raise LoadError(
            f"Upsert refused for {label}: the incoming data contains "
            f"{int(duplicated.sum())} record(s) with DUPLICATED key(s) "
            f"({', '.join(key_columns)}), e.g. [{']; ['.join(examples)}]. "
            f"Ambiguous duplicates are never resolved silently: either "
            f"deduplicate the data upstream, or set "
            f"'target.duplicate_keys_policy: last' to keep the last "
            f"occurrence of every key deterministically.")
    raise ConfigError(
        f"Unknown duplicate-keys policy {policy!r}. Supported policies: "
        f"'reject' (default) and 'last'.")


def count_existing_keys(connection: Connection, table: Table,
                        key_columns: Sequence[str],
                        keys: Iterable[tuple]) -> int:
    """How many of the given keys already exist in the destination.

    Used for the honest inserted/updated split: a row whose key exists is
    updated by the upsert, the others are inserted. Keys containing NULL
    never conflict (unique indexes treat NULLs as distinct), so they always
    count as inserts.
    """
    wanted = [key for key in keys
              if all(value is not None for value in key)]
    existing = 0
    single = len(key_columns) == 1
    for start in range(0, len(wanted), _KEY_CHUNK):
        chunk = wanted[start:start + _KEY_CHUNK]
        if single:
            column = table.c[key_columns[0]]
            values = [key[0] for key in chunk]
            if not values:
                continue
            statement = sa_select(func.count()).select_from(table).where(
                column.in_(values))
        else:
            clauses = [and_(*(table.c[column] == value
                              for column, value in zip(key_columns, key)))
                       for key in chunk]
            if not clauses:
                continue
            statement = sa_select(func.count()).select_from(table).where(
                or_(*clauses))
        existing += int(connection.execute(statement).scalar() or 0)
    return existing
