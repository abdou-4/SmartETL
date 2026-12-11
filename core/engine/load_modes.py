"""Loading-mode resolution and destructive-load confirmations.

The requested mode is checked against the CONFIGURED destination's own
``supported_load_modes`` declaration; 'refresh' additionally requires
an explicit ``confirm_refresh=True`` (and Parquet overwrite requires
``confirm_overwrite=True``).
"""

from __future__ import annotations

# Phase 3.1: source and destination connectors live in the
# connectors/ package; the engine resolves them through the
# registries.
from connectors import DESTINATION_CONNECTORS
from connectors.base import ConfigError

from core.engine.settings import (  # noqa: F401
    DEFAULT_LOAD_MODE,
    SUPPORTED_LOAD_MODES,
)

def resolve_load_mode(target: dict, load_mode: str | None = None) -> str:
    """Return the effective loading mode: CLI override, else the YAML mode.

    Phase 3.1: when the target names a registered destination, the mode is
    validated against THAT connector's declared supported_load_modes - a
    destination only ever gets a mode it explicitly supports. An unknown
    value is rejected with a clear configuration error, whether it comes
    from the command line or from the YAML file.

    Phase 3.3: when the YAML omits 'mode', the destination connector's own
    ``default_load_mode`` is used (``append`` for the tabular databases,
    ``overwrite`` for Parquet). Every existing configuration keeps its
    meaning.
    """
    connector_class = DESTINATION_CONNECTORS.get(target.get("type"))
    supported = (connector_class.supported_load_modes
                 if connector_class is not None else SUPPORTED_LOAD_MODES)
    default_mode = (getattr(connector_class, "default_load_mode",
                            DEFAULT_LOAD_MODE)
                    if connector_class is not None else DEFAULT_LOAD_MODE)
    mode = load_mode or target.get("mode", default_mode)
    if mode not in supported:
        raise ConfigError(
            f"Unknown loading mode {mode!r}. Supported modes: "
            f"{', '.join(sorted(supported))}."
        )
    return mode

def check_refresh_confirmation(mode: str, confirm_refresh: bool) -> None:
    """Refuse an unconfirmed destructive refresh before touching any database."""
    if mode == "refresh" and not confirm_refresh:
        raise ConfigError(
            "Refresh mode deletes the current content of the destination "
            "table before inserting the new records. For safety it must be "
            "confirmed explicitly: rerun with --confirm-refresh (CLI) or tick "
            "the confirmation checkbox (interface). Nothing was executed."
        )

def check_overwrite_confirmation(mode: str, confirm_overwrite: bool) -> None:
    """Refuse an unconfirmed Parquet overwrite before writing any file.

    Phase 3.3: overwriting a Parquet output replaces the WHOLE file, so the
    destructive load needs its own explicit confirmation - the file-based
    counterpart of --confirm-refresh.
    """
    if mode == "overwrite" and not confirm_overwrite:
        raise ConfigError(
            "Overwrite mode replaces the whole destination FILE with the "
            "newly transformed records (Parquet has no append or "
            "transactions). For safety it must be confirmed explicitly: "
            "rerun with --confirm-overwrite (CLI) or tick the confirmation "
            "checkbox (interface). Nothing was executed."
        )
