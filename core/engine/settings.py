"""Engine-wide settings and registry-derived constants.

Single source of truth for the project paths the engine needs, the
default execution settings and the frozensets DERIVED from the connector
registries (supported source/destination types, supported load modes,
file-backed types). Nothing here hardcodes a connector: registering a
connector in ``connectors.registry`` is enough for it to appear in these
sets.
"""

from __future__ import annotations

from pathlib import Path
# Phase 3.1: source and destination connectors live in the
# connectors/ package; the engine resolves them through the
# registries.
from connectors import DESTINATION_CONNECTORS, SOURCE_CONNECTORS

PROJECT_ROOT = Path(__file__).resolve().parent

LOG_DIR = PROJECT_ROOT / "logs"

LOG_FILE = LOG_DIR / "etl.log"

# Phase 3.1: the supported types are DISCOVERED from the connector
# registries, never hardcoded. Registering a connector makes its type valid
# in the configuration, visible to the CLI and to the interface.
SUPPORTED_SOURCE_TYPES = frozenset(SOURCE_CONNECTORS)

SUPPORTED_TARGET_TYPES = frozenset(DESTINATION_CONNECTORS)

# Loading modes supported by at least one registered destination. The engine
# checks the requested mode against the CONFIGURED destination's own
# 'supported_load_modes' declaration (see resolve_load_mode).
SUPPORTED_LOAD_MODES = frozenset(
    mode for connector_class in DESTINATION_CONNECTORS.values()
    for mode in connector_class.supported_load_modes
)

DEFAULT_LOAD_MODE = "append"

# Phase 3.4: batch / incremental execution defaults.
DEFAULT_BATCH_SIZE = 10_000

DEFAULT_STATE_PATH = "state/watermarks.json"

# File-backed connector types (Phase 3.3.1), discovered from the registries:
# a connector is file-backed when its configuration carries a required 'path'
# option pointing at a local file. Sources: CSV, JSON, Excel, Parquet,
# SQLite. Destinations: SQLite, DuckDB, Parquet (PostgreSQL is DSN-based).
# The source/destination collision check applies to EVERY combination of
# these types, not only to SQLite.
_FILE_PATH_SOURCE_TYPES = frozenset(
    type_name for type_name, connector_class in SOURCE_CONNECTORS.items()
    if "path" in connector_class.required_options
)

_FILE_PATH_DESTINATION_TYPES = frozenset(
    type_name for type_name, connector_class in DESTINATION_CONNECTORS.items()
    if "path" in connector_class.required_options
)

# Number of rows shown by the small previews of the visual interface (extracted
# sources, transformed output, database explorer).
PREVIEW_ROWS = 5
