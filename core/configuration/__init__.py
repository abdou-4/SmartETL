"""Configuration management, split by responsibility.

- ``document_io`` - round-trip YAML I/O, validation, backups, atomic saves
- ``common``      - shared document helpers
- ``targets``     - destination management (legacy + multi-destination)
- ``sources``     - source management
- ``flows``       - Multi-Flow management
- ``sections``    - transforms / quality / execution / AI sections

``config_service.py`` (project root) is the thin compatibility facade that
re-exports this package; existing callers keep importing ``config_service``.
"""
