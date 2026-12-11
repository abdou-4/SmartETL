"""Source extraction orchestration and incremental bookkeeping.

``_extract_source`` resolves a configured source through the source
connector registry; the watermark helpers read and stage the persistent
state used by incremental extraction (``core/state/watermarks.py``).
"""

from __future__ import annotations

from typing import Any
import pandas as pd
# Phase 3.1: source and destination connectors live in the
# connectors/ package; the engine resolves them through the
# registries.
from connectors import SOURCE_CONNECTORS, get_source_connector
from connectors.base import ExtractError

from core.state.watermarks import WatermarkStore

from core.engine.settings import (  # noqa: F401
    DEFAULT_STATE_PATH,
)

def _extract_source(source: dict) -> pd.DataFrame:
    """Extract one configured source through its registered connector.

    The connector returns an ExtractionResult; the engine (and the
    profiling engine) consume its DataFrame. An unknown source type is a
    configuration error - normally already rejected by validate_config.
    """
    return get_source_connector(source["type"]).extract(source).frame

def _incremental_sources(pipeline: dict) -> list[dict]:
    """Configured sources with ``incremental.enabled: true``.

    Only database sources that DECLARE incremental support are returned -
    validate_config already rejected an ``incremental`` section on any
    connector that does not declare it (file connectors), so the section
    cannot be silently ignored here either.
    """
    result = []
    for source in pipeline.get("sources") or []:
        if not isinstance(source, dict):
            continue
        incremental = source.get("incremental")
        if not isinstance(incremental, dict) or not incremental.get("enabled"):
            continue
        connector_class = SOURCE_CONNECTORS.get(source.get("type"))
        if connector_class is None or not connector_class.supports_incremental:
            continue
        result.append(source)
    return result

def _open_watermark_store(pipeline: dict) -> WatermarkStore | None:
    """The pipeline's watermark store, or None without incremental sources."""
    if not _incremental_sources(pipeline):
        return None
    state_path = str((pipeline.get("execution") or {}).get("state_path")
                     or DEFAULT_STATE_PATH)
    return WatermarkStore(state_path)

def _flow_state_key(pipeline_name: str, flow: dict) -> str:
    """The watermark namespace of ONE flow (Phase C).

    A legacy pipeline keeps the HISTORICAL key format - the bare pipeline
    name - so existing watermark files stay readable and writable without
    any migration. An explicit flow of a Multi-Flow configuration is
    namespaced as ``<pipeline>::flow::<flow name>``, so two flows that reuse
    the same source name never share (or overwrite) each other's state and a
    multi-flow run can never consume a legacy checkpoint of the bare
    pipeline key.
    """
    if flow.get("implicit"):
        return pipeline_name
    return f"{pipeline_name}::flow::{flow['name']}"

def flow_state_key(pipeline_name: str, flow_name: str | None) -> str:
    """Public namespacing helper (Phase D): the state key of ONE flow.

    ``flow_name`` is the NAME of an explicit flow of a Multi-Flow
    configuration (``None`` or the legacy pipeline name = the historical
    bare-pipeline key). The interface (Pipeline Configuration page) uses it
    to read the watermark of exactly the flow being edited - never another
    flow's and never the legacy checkpoint under the bare pipeline key.
    """
    if not flow_name:
        return pipeline_name
    return f"{pipeline_name}::flow::{flow_name}"

def _watermark_before(source: dict, store: WatermarkStore | None,
                      state_key: str) -> dict:
    """Effective starting watermark of one incremental source.

    ``state_key`` is the namespace the watermark is stored under: the bare
    pipeline name for the legacy single-pipeline form, ``<pipeline>::flow::
    <flow name>`` for an explicit flow of a Multi-Flow configuration (see
    ``_flow_state_key``).

    ``saved`` is the stored watermark of the last successful run;
    ``effective`` is the value the extraction filters with (the saved one,
    else the configured ``initial_value``, else None = extract everything).
    A corrupted state file raises StateStoreError HERE, before any data is
    read or written - the state is never silently reset.
    """
    incremental = source["incremental"]
    column = str(incremental["watermark_column"])
    saved = store.read(state_key, str(source["name"])) if store else None
    initial = incremental.get("initial_value")
    effective = saved if saved is not None else initial
    return {"source": str(source["name"]), "column": column,
            "saved": saved, "initial": initial, "effective": effective,
            "after": None, "advanced": False}

def _max_watermark_value(frame: pd.DataFrame, column: str,
                         source_name: str) -> Any:
    """The highest raw watermark value of an extracted dataset (or None).

    The next watermark is computed from the RAW extracted records - not
    from transformed ones, where the column might have been renamed or
    removed (the transformation steps run AFTER this in the full mode; in
    batch mode the raw value is captured per batch before transforming).
    An empty result returns None: the watermark is NOT advanced.
    """
    if column not in frame.columns:
        raise ExtractError(
            f"Incremental extraction of source '{source_name}' returned no "
            f"watermark column '{column}' - the next watermark cannot be "
            f"computed. Include the column in the source data.")
    series = frame[column].dropna()
    if series.empty:
        return None
    value = series.max()
    if hasattr(value, "to_pydatetime"):       # pandas Timestamp -> datetime
        value = value.to_pydatetime()
    elif hasattr(value, "item") and not isinstance(value, str):
        value = value.item()                  # numpy scalar -> Python native
    return value
