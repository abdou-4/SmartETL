"""Destination connectors (one module per registered destination type).

- ``postgres_target`` - PostgreSQL (append + transactional refresh + upsert)
- ``sqlite_target``   - SQLite files (append + refresh + upsert)
- ``duckdb_target``   - DuckDB files (native Python API, transactions, schemas)
- ``parquet_target``  - Parquet files (append requires confirmation to overwrite)

Every connector implements the ``DestinationConnector`` contract from
``connectors.base`` and registers itself in the shared registry. The old
``connectors.<name>_target`` import paths keep working through thin
compatibility shims at the package root.
"""
