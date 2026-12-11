"""Source connectors (one module per registered source type).

- ``csv_source``      - CSV / delimited text files
- ``json_source``     - JSON and JSON Lines files
- ``excel_source``    - Excel (.xlsx/.xlsm) workbooks
- ``parquet_source``  - Parquet files (PyArrow engine)
- ``mysql_source``    - MySQL databases (read-only)
- ``postgres_source`` - PostgreSQL databases (read-only)
- ``sqlite_source``   - SQLite databases (strictly read-only)
- ``mongodb_source``  - MongoDB collections (read-only, PyMongo)

Every connector implements the ``SourceConnector`` contract from
``connectors.base`` and registers itself in the shared registry. The old
``connectors.<name>_source`` import paths keep working through thin
compatibility shims at the package root.
"""
