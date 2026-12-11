"""Read-only source explorers for the Connections page: database, file
and MongoDB exploration through the connectors' own read-only
operations (with st.cache_resource caching of inspection results).
"""

from __future__ import annotations

import html as _html
import re
from pathlib import Path
import pandas as pd
import streamlit as st
import etl  # noqa: E402  (shared engine - the interface has no second one)
from connectors import SOURCE_CONNECTORS

from ui.services.display import (  # noqa: F401
    parse_database_name,
    sanitize_error,
)
from ui.components.widgets import section_label

import ui.state as _ui_state  # noqa: F401
import ui.services.registry as registry  # noqa: F401

def _cached_database_inspection(connector, type_name: str, resource: str | None,
                                force_refresh: bool,
                                key_ns: str = "") -> dict | None:
    """Inspect the database once and keep the result in the session.

    Phase 3.1: the inspection is performed by the source CONNECTOR (never by
    a second database implementation in the interface). Phase 3.2: every
    connector type gets its own cache key, so a MySQL, PostgreSQL and SQLite
    source can coexist on the page without overwriting each other's state.
    Only the metadata (schema/table names, connection status) is cached -
    never the DSN, a file path with credentials or any credential. Nothing
    is queried again until the user clicks the explicit Refresh button.
    Phase D: ``key_ns`` namespaces the cache per FLOW, so two flows reusing
    one connector type (even one source name) never share cached state.
    """
    key = f"{key_ns}ds_{type_name}_inspection"
    if force_refresh or key not in st.session_state:
        if not resource:
            st.session_state[key] = None
        elif getattr(connector, "supports_schemas", False):
            st.session_state[key] = connector.inspect_schemas(resource)
        else:
            st.session_state[key] = connector.inspect_database(resource)
    return st.session_state[key]

def _cached_table_details(connector, type_name: str, resource: str | None,
                          table: str, schema: str | None,
                          force_refresh: bool,
                          key_ns: str = "") -> dict | None:
    """Schema, record count and preview of one table (cached per selection)."""
    key = f"{key_ns}ds_{type_name}_table_details"
    cache = st.session_state.setdefault(key, {})
    cache_key = f"{schema}.{table}" if schema else table
    if force_refresh:
        cache.clear()
    if cache_key not in cache:
        cache[cache_key] = None if not resource else {
            "description": connector.describe_table(resource, table,
                                                    schema=schema),
            "preview": connector.preview_table_rows(resource, table, limit=10,
                                                    schema=schema),
        }
    return cache.get(cache_key)

def _dsn_variable_name(source: dict) -> str:
    """Name of the environment variable behind a raw ``${VAR}`` placeholder."""
    match = re.match(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}",
                     str(source.get("raw_dsn", "")))
    return match.group(1) if match else "the DSN variable"

def _explorer_resource(type_name: str, source: dict) -> str | None:
    """Connection resource of one source, resolved through its connector.

    The connector decides what its resource is (an expanded DSN for MySQL /
    PostgreSQL, the read-only file path for SQLite) and the interface only
    forwards it to the connector's read-only inspection calls. It is never
    displayed, logged or cached.
    """
    connector = registry.get_source_connector(type_name)
    return connector.explorer_resource(source, base_dir=_ui_state.active_config_path().parent,
                                       expand=etl._expand_env)

def render_database_explorer(view: dict, type_name: str,
                             force_refresh: bool,
                             key_ns: str = "") -> None:
    """Read-only explorer for a configured DATABASE source (via its connector).

    The layout is shared by every database-kind connector (MySQL,
    PostgreSQL, SQLite - Phase 3.2): all data comes from the connector's
    read-only inspection helpers, never from a second connection layer in
    the interface. Connectors that declare ``supports_schemas`` (PostgreSQL)
    additionally get a schema selector; the configured ETL tables are
    visually distinguished from the other discovered tables.
    """
    connector_class = SOURCE_CONNECTORS.get(type_name)
    connector = registry.get_source_connector(type_name)
    label = connector_class.display_name if connector_class else type_name
    section_label(connector.explorer_title or label)
    sources = [source for source in view["sources"]
               if source["type"] == type_name]
    if not sources:
        st.info(f"No {label} source is configured in config.yaml.")
        return
    source = sources[0]
    resource = _explorer_resource(type_name, source)
    if resource is None:
        if "raw_dsn" in source:
            variable = _dsn_variable_name(source)
            st.warning(f"{variable} is not set in this environment, so the "
                       "database cannot be inspected. Put it in the project's "
                       "`.env` file (created automatically at the project "
                       "root) or export it, then click Refresh metadata.")
        else:
            st.warning("The configured database file is not available in this "
                       "environment, so it cannot be inspected.")
        return

    if "raw_dsn" in source:
        database_name = parse_database_name(resource)
        st.caption(f"Configured database: **{database_name or '(unknown)'}** - "
                   "credentials are never displayed.")
    else:
        file_name = source.get("file_name") or source.get("path", "")
        st.caption(f"Configured database file: **{file_name}** - opened "
                   "strictly read-only.")

    inspection = _cached_database_inspection(connector, type_name, resource,
                                             force_refresh, key_ns=key_ns)
    if inspection is None:
        st.warning("Database metadata has not been loaded yet - click "
                   "Refresh metadata.")
        return
    if not inspection["connected"]:
        st.error(f"{label} is unreachable: {inspection['error']}")
        return

    etl_tables = [str(table) for table in
                  connector.explorer_etl_tables(source)]

    # ---- schemas (PostgreSQL) or the flat table list (MySQL, SQLite) ------- #
    schemas = inspection.get("schemas")
    if connector_class is not None and connector_class.supports_schemas \
            and schemas is not None:
        st.markdown(f'**Connection status:** '
                    f'<span class="etl-chip success">connected</span> - '
                    f'{len(schemas)} schema(s) found (system catalogs are '
                    f'hidden)', unsafe_allow_html=True)
        configured_schema = source.get("schema", "public")
        if not schemas:
            st.info("No user schema found in this database.")
            return
        left, right = st.columns([1, 2])
        with left:
            schema_names = [entry["name"] for entry in schemas]
            default_index = (schema_names.index(configured_schema)
                             if configured_schema in schema_names else 0)
            selected_schema = st.selectbox(
                "Schemas in the database", schema_names,
                index=default_index,
                key=f"{key_ns}ds_{type_name}_schema")
            tables = next((entry["tables"] for entry in schemas
                           if entry["name"] == selected_schema), [])
        with right:
            st.caption(f"ETL table(s) in schema **{selected_schema}**: "
                       f"{', '.join(etl_tables) if etl_tables else '(none)'}")
    else:
        st.markdown(f'**Connection status:** '
                    f'<span class="etl-chip success">connected</span> - '
                    f'{len(inspection["tables"])} table(s) found',
                    unsafe_allow_html=True)
        if etl_tables:
            st.caption(f"ETL source(s) in this database: "
                       f"**{', '.join(etl_tables)}**"
                       + (f" - extraction query: `{source.get('query', '')}`"
                          if source.get("query") else ""))
        if not inspection["tables"]:
            st.info("No table found in this database.")
            return
        tables = list(inspection["tables"])
        selected_schema = None                  # single-schema database

    left, right = st.columns([1, 2])
    with left:
        if not tables:
            st.info("No table found in this schema.")
            selected = None
        else:
            selected = st.selectbox("Tables in the database",
                                    tables,
                                    key=f"{key_ns}ds_{type_name}_table")
            tag_html = (' <span class="etl-tag source">ETL source</span>'
                        if selected in etl_tables else "")
            st.markdown(f"**{_html.escape(str(selected))}**{tag_html}",
                        unsafe_allow_html=True)
    if selected is None:
        with right:
            st.caption("Select a schema that contains tables.")
        return
    with right:
        details = _cached_table_details(connector, type_name, resource,
                                        selected, selected_schema,
                                        force_refresh, key_ns=key_ns)
        if details is None:
            st.warning("Table details have not been loaded yet.")
            return
        description = details["description"]
        if description["error"]:
            st.error(f"Could not describe table '{selected}': "
                     f"{description['error']}")
            return
        if not description["found"]:
            st.error(f"Table '{selected}' no longer exists.")
            return
        columns = description["columns"]
        st.markdown(f"**Columns:** {len(columns)} - **Records:** "
                    f"{description['record_count'] if description['record_count'] is not None else '—'}")
        st.dataframe(
            pd.DataFrame([{"column": column["name"],
                           "type": column["type"],
                           "nullable": column["nullable"]}
                          for column in columns]),
            hide_index=True, height=200)
        st.caption(f"Preview of '{selected}' (read-only, first "
                   f"{len(details['preview'])} record(s)):")
        st.dataframe(details["preview"], hide_index=True, height=240)

_FILE_EXTRA_LABELS = {
    "separator": "Separator",
    "structure": "Structure",
    "orientation": "Orientation",
    "encoding": "Encoding",
    "lines": "JSON Lines",
    "sheet_names": "Available sheets",
    "selected_sheet": "Sheet used for the ETL",
    "sheet_selection": "Sheet selection",
    "header_row": "Header row",
    "num_rows": "Rows (Parquet metadata)",
    "format_version": "Parquet format version",
    "location": "Location",
}

def render_file_explorer(view: dict, type_name: str,
                         force_refresh: bool = False,
                         key_ns: str = "") -> None:
    """Read-only explorer for configured FILE sources (via their connector).

    Phase 3.2: ONE generic layout for every file-kind connector (CSV, JSON,
    Excel, Parquet). The data always comes from the connector's metadata and
    preview - the interface has no per-format reading code of its own.
    ``force_refresh`` is accepted for the shared page signature and unused:
    a file's metadata is re-read on every page run, nothing is cached.
    """
    connector_class = SOURCE_CONNECTORS.get(type_name)
    connector = registry.get_source_connector(type_name)
    label = connector_class.display_name if connector_class else type_name
    section_label(connector_class.explorer_title if connector_class
                  else label)
    sources = [source for source in view["sources"]
               if source["type"] == type_name]
    if not sources:
        st.info(f"No {label} source is configured in config.yaml.")
        return

    labels = [f"{source['name']} - {source.get('file_name', Path(str(source.get('path', ''))).name)}"
              for source in sources]
    chosen = st.radio(f"Configured {label} sources", labels, horizontal=False,
                      key=f"{key_ns}ds_{type_name}_selection")
    raw_source = sources[labels.index(chosen)]

    # The view holds the RAW YAML values (relative paths): the connector's
    # normalize_config resolves them exactly like a pipeline run does.
    source = connector.normalize_config(raw_source,
                                        base_dir=_ui_state.active_config_path().parent)

    metadata = connector.get_metadata(source)

    st.markdown(f"**{source.get('file_name', Path(str(source.get('path', ''))).name)}**")
    rows = [f"**Location:** `{source.get('path', '')}`",
            f"**Availability:** "
            f"{'available' if metadata.available else 'missing / unreadable'}"]
    for key, value in metadata.extra.items():
        if key in {"file_name", "location", "column_count", "etl_tables"}:
            continue
        label_text = _FILE_EXTRA_LABELS.get(key, key.replace("_", " "))
        if isinstance(value, list):
            value = ", ".join(str(item) for item in value)
        rows.append(f"**{label_text}:** {value}")
    if metadata.error is None:
        rows.append(f"**Columns:** {metadata.extra.get('column_count',
                                                        len(metadata.columns or []))}")
        rows.append(f"**Records:** "
                    f"{metadata.record_count if metadata.record_count is not None else '—'}")
    st.markdown("\n\n".join(rows))

    if metadata.error:
        st.error(metadata.error)
        return

    preview = connector.preview(source, limit=etl.PREVIEW_ROWS + 5)
    left, right = st.columns([1, 2])
    with left:
        st.caption("Column names and data types:")
        st.dataframe(
            pd.DataFrame({"column": metadata.columns or [],
                          "dtype": metadata.dtypes or []}),
            hide_index=True, height=220)
        if metadata.extra.get("parquet_schema"):
            st.caption("Stored Parquet schema (Arrow types, as stored in the "
                       "file):")
            st.dataframe(
                pd.DataFrame(metadata.extra["parquet_schema"]),
                hide_index=True, height=180)
    with right:
        st.caption(f"Preview (first {len(preview)} record(s)):")
        st.dataframe(preview, hide_index=True, height=220)

def _raw_configured_source(display_source: dict, config_document: dict,
                           source_type: str) -> dict | None:
    """Find the original source entry behind a credential-safe display view.

    ``describe_config`` intentionally strips connection URIs before passing
    source details to Streamlit. Explorers must use the raw YAML entry for
    validation/normalization, while continuing to render only the sanitized
    display view. Matching both name and type prevents selecting a different
    source if names are reused across connector types.
    """
    pipeline = config_document.get("pipeline", {})
    raw_sources = pipeline.get("sources", []) if isinstance(pipeline, dict) else []
    wanted_name = str(display_source.get("name", ""))
    for candidate in raw_sources if isinstance(raw_sources, list) else []:
        if (isinstance(candidate, dict)
                and str(candidate.get("name", "")) == wanted_name
                and str(candidate.get("type", "")) == str(source_type)):
            return dict(candidate)
    return None

def render_mongodb_explorer(view: dict, type_name: str,
                           force_refresh: bool = False,
                           raw_config: dict | None = None,
                           key_ns: str = "") -> None:
    """Read-only MongoDB explorer using raw config only for private operations."""
    connector_class = SOURCE_CONNECTORS.get(type_name)
    connector = registry.get_source_connector(type_name)
    label = connector_class.display_name if connector_class else type_name
    section_label(connector.explorer_title or label)
    sources = [source for source in view["sources"]
               if source["type"] == type_name]
    if not sources:
        st.info(f"No {label} source is configured in config.yaml.")
        return

    if len(sources) == 1:
        display_source = sources[0]
    else:
        names = [str(entry.get("name", "(unnamed)")) for entry in sources]
        selected_name = st.radio(
            "Configured MongoDB sources", names, horizontal=False,
            key=f"{key_ns}ds_mongodb_source_selection")
        display_source = sources[names.index(selected_name)]

    # The view is deliberately credential-safe and does not contain ``uri``.
    # Reload/pass the raw YAML separately for internal validation and env
    # expansion; never render that object or retain its URI in session state.
    try:
        document = raw_config if raw_config is not None else etl.load_config(_ui_state.active_config_path())
    except etl.ConfigError as exc:
        st.error("MongoDB configuration could not be read: "
                 + sanitize_error(str(exc)))
        return
    source = _raw_configured_source(display_source, document, type_name)
    if source is None:
        st.error("The MongoDB source changed while the explorer was loading. "
                 "Reload the Connections page and try again.")
        return

    # st.text renders configured identifiers literally (not as Markdown), so
    # unusual collection/database names cannot inject formatting or links.
    st.text(
        f"Configured database: {display_source.get('database', '(not set)')} · "
        f"ETL collection: {display_source.get('collection', '(not set)')}")
    st.caption("Credentials stay in .env and are never displayed.")
    validation_errors = connector.validate_config(source)
    if validation_errors:
        st.warning("MongoDB source configuration needs attention before it can be inspected.")
        for error in validation_errors:
            st.text(sanitize_error(error))
        return
    try:
        normalized = connector.normalize_config(
            source, base_dir=_ui_state.active_config_path().parent, expand=etl._expand_env)
    except etl.ConfigError as exc:
        st.warning(f"MongoDB cannot be inspected yet: {sanitize_error(str(exc))}")
        return

    source_name = str(source.get("name", "mongodb"))
    cache_key = f"{key_ns}ds_mongodb_metadata_{source_name}"
    if force_refresh or cache_key not in st.session_state:
        connection = connector.test_connection(normalized)
        metadata = connector.get_metadata(normalized) if connection.get("available") else None
        st.session_state[cache_key] = {
            "connection": connection,
            "metadata": metadata.as_dict() if metadata is not None else None,
        }
    cached = st.session_state.get(cache_key) or {}
    connection = cached.get("connection") or {"available": False,
                                                "error": "Metadata unavailable."}
    if not connection.get("available"):
        st.error("MongoDB is unreachable: "
                 + sanitize_error(connection.get("error") or "connection failed"))
        return

    metadata = cached.get("metadata") or {}
    extra = metadata.get("extra") or {}
    collections = list(extra.get("collections") or [])
    st.markdown(
        f'<span class="etl-chip success">connected</span> · '
        f'{len(collections)} user collection(s) found',
        unsafe_allow_html=True)

    configured = str(source.get("collection", ""))
    if configured and configured not in collections:
        st.warning(
            "The configured ETL collection was not found. Choose an existing "
            "collection below or correct the source configuration.")
        st.text(f"Configured collection: {configured}")
    if not collections:
        st.info("No user collections were found in this database.")
        return

    default_index = collections.index(configured) if configured in collections else 0
    selected_collection = st.selectbox(
        "Collections in the database", collections, index=default_index,
        key=f"{key_ns}ds_mongodb_collection_{source_name}")
    tag = (' <span class="etl-tag source">ETL source</span>'
           if selected_collection == configured else "")
    st.markdown(f"**{_html.escape(selected_collection)}**{tag}",
                unsafe_allow_html=True)

    # Collection schema and preview are reused across Streamlit reruns. A
    # deliberate metadata refresh invalidates both the connection metadata
    # above and this selected-collection view.
    view_key = (f"{key_ns}ds_mongodb_view_{source_name}_"
                f"{selected_collection}")
    try:
        if force_refresh or view_key not in st.session_state:
            description = connector.describe_collection(
                normalized, selected_collection)
            preview = (
                connector.preview_collection(
                    normalized, selected_collection,
                    limit=etl.PREVIEW_ROWS + 5)
                if description.get("found") and not description.get("error")
                else pd.DataFrame())
            st.session_state[view_key] = {
                "description": description, "preview": preview}
        collection_view = st.session_state[view_key]
        description = collection_view.get("description") or {}
        preview = collection_view.get("preview")
        if description.get("error"):
            st.error("Could not describe collection: "
                     + sanitize_error(description["error"]))
            return
        if not description.get("found"):
            st.warning("This collection is no longer available. Refresh metadata.")
            return
        left, right = st.columns([1, 2])
        with left:
            st.caption("Fields inferred from a bounded document sample:")
            columns = description.get("columns") or []
            if columns:
                st.dataframe(pd.DataFrame(columns), hide_index=True,
                             height=220)
            else:
                st.info("The collection contains no documents to infer a schema.")
        with right:
            st.metric("Matching documents", description.get("record_count", 0))
            st.caption(f"Read-only preview · {len(preview)} document(s)")
            if preview is None or preview.empty:
                st.info("No documents match the configured filter in this collection.")
            else:
                st.dataframe(preview, hide_index=True, height=240)
    except etl.ExtractError as exc:
        st.error(sanitize_error(str(exc)))

# Explorer layouts by connector kind (Phase 3.1). The page below iterates
# over the REGISTERED connectors and renders each one with the layout its
# kind declares - registering a new connector of an existing kind makes it
# appear here automatically, without touching this mapping.
SOURCE_EXPLORERS = {
    "database": render_database_explorer,
    "file": render_file_explorer,
    "mongodb": render_mongodb_explorer,
}
