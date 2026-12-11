"""SQLite destination connector (Phase 3.3) - write to a local .db file.

The loading behaviour (append, transactional refresh, file and table
creation rules, rollback guarantees) is the shared implementation in
``sql_destination.py``; this module only declares what is specific to
SQLite: the URL scheme, the accepted file extensions and the form the
Pipeline Configuration page renders.

Safety:

- the file is an OUTPUT owned by the pipeline: a missing file is only
  created when ``create_if_missing: true`` is explicitly configured (and
  its missing parent directories are created with it);
- a missing table is created from the DataFrame types; an existing table is
  never dropped or altered - refresh replaces its content in ONE transaction
  with a rollback on failure, so constraints and indexes are preserved;
- a destination file must never overwrite the file of a configured source:
  ``etl.validate_config`` rejects every such combination before anything
  runs (all file-backed connectors, not only SQLite);
"""

from __future__ import annotations

from connectors.base import DestinationConnector
from connectors.sql_destination import SqlTableDestination
from connectors.upsert import normalize_key_columns  # noqa: F401 (re-export)

SUPPORTED_SUFFIXES = (".db", ".sqlite", ".sqlite3")


class SqliteDestinationConnector(SqlTableDestination):
    """Loads the transformed records into a local SQLite database file."""

    type_name = "sqlite"
    display_name = "SQLite"
    description = ("Load the transformed records into a local SQLite database "
                   "file (append, transactional refresh, or upsert).")
    url_prefix = "sqlite:///"
    file_suffixes = SUPPORTED_SUFFIXES
    supports_schemas = False
    default_schema = None
    creates_schemas = False
    required_options = frozenset({"path", "table"})
    # 'column_mapping' is implemented by the shared SqlTableDestination
    # loader (DataFrame columns are renamed before the insert), so it is a
    # declared, valid option here (Phase 3.3.1). 'key_columns' and
    # 'duplicate_keys_policy' are the Phase 3.4 Upsert settings.
    optional_options = frozenset({"mode", "create_if_missing",
                                  "allow_empty_refresh", "column_mapping",
                                  "key_columns", "duplicate_keys_policy"})
    supported_load_modes = frozenset({"append", "refresh", "upsert"})
    default_load_mode = "append"
    supports_batch_loading = True
    # Phase 3 metadata: loads run in transactions (rollback on failure).
    transactional_loads = True
    config_form = (
        {"key": "path", "label": "Database file path", "kind": "path",
         "help": "Output file (.db / .sqlite / .sqlite3). Relative paths are "
                 "resolved against the configuration file's directory."},
        {"key": "table", "label": "Table", "kind": "text",
         "help": "Destination table; a missing table is created from the "
                 "DataFrame types, an existing one is never altered."},
        {"key": "mode", "label": "Loading mode", "kind": "mode"},
        {"key": "create_if_missing", "label": "Create the file if missing",
         "kind": "bool", "default": False,
         "help": "Allow the pipeline to create the database file on the "
                 "first load (including its parent directories). Without "
                 "it, a missing file stops the run."},
        {"key": "column_mapping", "label": "Column mapping", "kind": "mapping",
         "help": "Optional, format: source:destination, e.g. id:client_id. "
                 "Renames DataFrame columns before the insert."},
        # Advanced settings (Phase 3.3.1): the declared options above are
        # the everyday fields; the safety switches live in the Advanced
        # Settings section of the Pipeline Configuration page.
        {"key": "allow_empty_refresh", "label": "Allow empty refresh",
         "kind": "bool", "default": False, "advanced": True,
         "help": "Allow a refresh whose transformed dataset is EMPTY (it "
                 "would erase the whole table). Off by default: an empty "
                 "refresh is refused and nothing is deleted."},
        # Phase 3.4 Upsert settings: only used when the mode is 'upsert'.
        {"key": "key_columns", "label": "Upsert key columns", "kind": "columns",
         "help": "Required for Upsert: the destination column(s) that "
                 "identify a record, comma separated. The table needs a "
                 "PRIMARY KEY or UNIQUE constraint on exactly those "
                 "columns; Upsert never creates a table."},
        {"key": "duplicate_keys_policy", "label": "Duplicate keys policy",
         "kind": "text", "default": "", "advanced": True,
         "help": "What to do with duplicate keys INSIDE the incoming data "
                 "in Upsert mode: leave empty for the default 'reject' "
                 "(refuse with an actionable error) or set 'last' (keep "
                 "the last occurrence deterministically)."},
    )


# Re-exported for the interface and the tests (the base class is importable
# from this module too, mirroring the other connector modules).
assert issubclass(SqliteDestinationConnector, DestinationConnector)
