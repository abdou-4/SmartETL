"""Connections page: one metadata-driven place to inspect and configure
the registered SOURCE and DESTINATION connectors of the active project.

Phase 4 Stage 3. The page replaces the former Data Sources navigation
experience and keeps its read-only explorers (file preview, database and
MongoDB inspection) as the "Explore configured sources" section.

Everything on this page is generated from the Phase 3 discovery layer
(``core/discovery.py``) - the ONE question-answering interface over the
connector registries. The UI introduces no second registry and no
hardcoded per-connector form:

- ``available_sources()`` / ``available_destinations()`` - the connector
  choices (a newly registered connector appears automatically);
- ``component_config_schema()`` - the ``ConfigField`` metadata every form
  is generated from (labels, help text, required/optional status,
  defaults, options, numeric constraints, sensitive and advanced
  designations);
- ``validate_component_config()`` - the per-connection checks the engine
  itself runs at configuration time. The save path validates AGAIN with
  the authoritative ``etl.validate_config`` through ``config_service``.

Capabilities are displayed exactly as the metadata advertises them -
nothing is inferred and no capability is invented. Connection testing is
offered ONLY for connectors that really implement ``test_connection``
(checked on the connector object itself, never assumed from the role -
some destinations may not implement it). Source previews are bounded and
strictly read-only through the connectors' existing ``preview`` contract:
the page never accepts a query to execute and never writes to a source.

Sensitive fields follow the metadata ``sensitive`` designation: credential
fields are declared as ``env_var`` widgets (the credential value stays in
``.env``; only the variable NAME is typed into the interface) and any
already-configured sensitive value is never echoed back. Failures are
reported through ``sanitize_error`` - no credential ever reaches a
message, a log or the rendered output.

Sources and destinations are managed SEPARATELY (role switch at the top
of the page); both roles respect the active configuration context
(Stage 1/2) and, for Multi-Flow projects, the selected flow (Phase D).
Every edit goes through the shared configuration service mutators - the
page never writes YAML itself and never rewrites other sections.
"""

from __future__ import annotations

from typing import Any, Callable

import streamlit as st
import etl  # noqa: E402  (shared engine - the interface has no second one)
import config_service  # noqa: E402  (shared configuration service)
from core.discovery import (available_destinations, available_sources,
                            component_config_schema, UnknownComponentError,
                            validate_component_config)
from connectors import SOURCE_CONNECTORS  # noqa: F401 (explorer iteration)

from ui.components.widgets import (  # noqa: F401
    config_read_error,
    page_header,
    section_label,
)

from ui.services.display import (  # noqa: F401
    LOAD_MODE_LABELS,
    _env_var_name,
    configured_flow_names,
    describe_config,
    flow_raw_sections,
    format_column_list,
    format_column_mapping,
    is_multi_flow,
    parse_column_list_text,
    parse_column_mapping_text,
    sanitize_error,
)

from ui.services.forms import (  # noqa: F401
    _mask_source_config,
    _mask_target_config,
    _save_configuration,
    _test_destination_availability,
    _test_source_availability,
)

from ui.services.explorers import (  # noqa: F401
    SOURCE_EXPLORERS,
)

import ui.state as _ui_state  # noqa: F401
import ui.services.registry as registry  # noqa: F401

# Bounded preview sizes. The preview NEVER reads beyond the selected limit
# and never accepts a query: it uses the connector's own read-only
# ``preview`` contract on the CONFIGURED connection details.
PREVIEW_LIMIT_CHOICES: tuple[int, ...] = (5, 10, 20, 50)

ROLE_SOURCES = "Sources"
ROLE_DESTINATIONS = "Destinations"
_ROLE_KEY = "conn_role_selection"
_FLOW_KEY = "conn_flow_selection"


# --------------------------------------------------------------------------- #
# Discovery-backed metadata helpers (the single metadata interface)
# --------------------------------------------------------------------------- #


def _metadata_entries(kind: str) -> list[dict[str, Any]]:
    """The registered connectors of one role, from ``core.discovery``."""
    return available_sources() if kind == "source" \
        else available_destinations()


def _metadata_entry(kind: str, identifier: str) -> dict[str, Any] | None:
    """The discovery metadata of ONE connector (or ``None`` if unknown)."""
    for entry in _metadata_entries(kind):
        if entry["identifier"] == identifier:
            return entry
    return None


def _form_schema(kind: str, identifier: str) -> list[dict[str, Any]] | None:
    """The ``ConfigField`` descriptors of one connector (or ``None``).

    This is the metadata the forms are generated from - labels, help
    text, required/optional status, defaults, options, constraints and
    the sensitive/advanced designations.
    """
    try:
        return component_config_schema(kind, identifier)
    except UnknownComponentError:
        return None


def split_config_fields(schema: list[dict[str, Any]]) -> tuple[
        list[dict[str, Any]], list[dict[str, Any]]]:
    """Split one metadata schema into ``(main_fields, advanced_fields)``.

    Fields declared ``advanced: True`` (the safety switches) are rendered
    inside an Advanced Settings expander so they stay visible and editable
    without cluttering the everyday form.
    """
    main = [field for field in schema if not field.get("advanced")]
    advanced = [field for field in schema if field.get("advanced")]
    return main, advanced


def supports_connection_test(kind: str, identifier: str) -> bool:
    """True ONLY when THIS connector really implements ``test_connection``.

    The check inspects the actual connector object - the page never
    assumes a capability from the role. A destination (or source) whose
    class does not provide the operation simply gets no test action.
    """
    try:
        connector = (registry.get_source_connector(identifier)
                     if kind == "source"
                     else registry.get_destination_connector(identifier))
    except (LookupError, etl.ConfigError):
        return False
    return callable(getattr(connector, "test_connection", None))


def supports_source_preview(identifier: str) -> bool:
    """True when the source connector really implements ``preview``."""
    try:
        connector = registry.get_source_connector(identifier)
    except (LookupError, etl.ConfigError):
        return False
    return callable(getattr(connector, "preview", None))


# --------------------------------------------------------------------------- #
# Metadata-driven forms
# --------------------------------------------------------------------------- #


def initial_form_values(schema: list[dict[str, Any]],
                        current_entry: dict | None,
                        metadata: dict[str, Any] | None = None) -> dict:
    """Credential-safe prefill for one metadata form.

    The configured entry of the SAME connector type prefills the widgets:
    ``env_var`` fields hold the NAME of the environment variable (never
    the value), ``mapping``/``columns`` fields are formatted back to
    their text notation, ``json`` fields are pretty-printed. Values are
    only carried over when the entry IS this connector type.
    """
    metadata = metadata or {}
    current = current_entry if isinstance(current_entry, dict) else {}
    values: dict[str, Any] = {}
    for field in schema:
        key = field["key"]
        kind = field.get("kind", "text")
        existing = current.get(key)
        if kind == "mode":
            default_mode = (metadata.get("default_load_mode")
                            or field.get("default") or "append")
            values[key] = str(existing) if existing else str(default_mode)
        elif kind == "env_var":
            values[key] = _env_var_name(existing) if existing else ""
        elif kind == "json":
            if existing is not None:
                import json as _json
                values[key] = _json.dumps(existing, indent=2,
                                          ensure_ascii=False)
            else:
                import json as _json
                values[key] = _json.dumps(field.get("default") or {},
                                          indent=2, ensure_ascii=False)
        elif kind == "mapping":
            values[key] = format_column_mapping(existing) if existing else ""
        elif kind == "columns":
            values[key] = format_column_list(existing) if existing else ""
        elif kind == "bool":
            if existing is not None:
                values[key] = bool(existing)
            else:
                values[key] = bool(field.get("default") or False)
        elif existing is not None:
            values[key] = str(existing)
        elif field.get("default") is not None:
            values[key] = str(field.get("default"))
        else:
            values[key] = ""
    return values


def render_connector_form(schema: list[dict[str, Any]], initial: dict,
                          prefix: str,
                          supported_modes: tuple[str, ...] = (),
                          required_keys: frozenset[str] | set[str] = frozenset(),
                          sensitive_keys: frozenset[str] | set[str] = frozenset()
                          ) -> dict:
    """Render ONE connector's form from its ``ConfigField`` metadata.

    Widget kinds (``FORM_FIELD_KINDS`` vocabulary from the metadata):
    ``env_var`` fields hold the NAME of an environment variable (the
    credential value stays in .env - passwords are never typed into the
    interface); ``bool`` fields are checkboxes; ``int`` fields honour the
    metadata ``min_value``/``max_value`` constraints when declared;
    ``mode`` fields offer exactly the load modes the connector metadata
    advertises; ``json`` fields use a multiline editor parsed as objects;
    ``text`` fields with declared ``options`` render as a choice. Required
    fields are marked with ``*``; the metadata ``help`` text travels with
    every widget. A field declared ``sensitive`` but WITHOUT the env-var
    notation is rendered as a masked input that never echoes back the
    configured value (leaving it blank keeps the configured value).
    Advanced fields (metadata ``advanced: True``) go into an expander.
    """
    values: dict = {}
    main_fields, advanced_fields = split_config_fields(schema)

    def _render_field(field: dict) -> None:
        key = field["key"]
        kind = field.get("kind", "text")
        label = str(field.get("label") or key)
        if key in required_keys:
            label = f"{label} *"
        help_text = field.get("help", "")
        widget_key = f"{prefix}{key}"
        current = initial.get(key)
        options = [str(option) for option in field.get("options", ()) or ()]
        if kind == "env_var":
            values[key] = st.text_input(
                label, value=str(current or ""), key=widget_key,
                help=help_text, placeholder="MY_VARIABLE")
        elif kind == "bool":
            values[key] = st.checkbox(label, value=bool(current),
                                      key=widget_key, help=help_text)
        elif kind == "json":
            values[key] = st.text_area(
                label, value=str(current or "{}"), key=widget_key,
                help=help_text, height=100)
        elif kind == "mode":
            modes = sorted(supported_modes) or [str(current or "append")]
            index = modes.index(current) if current in modes else 0
            values[key] = st.radio(
                label, modes, index=index, key=widget_key, help=help_text,
                format_func=lambda value: LOAD_MODE_LABELS.get(value, value),
                horizontal=True)
        elif kind == "int" and (field.get("min_value") is not None
                                or field.get("max_value") is not None):
            raw_value = current if current not in (None, "") \
                else (field.get("default") or 0)
            try:
                number = int(raw_value)
            except (TypeError, ValueError):
                number = 0
            values[key] = st.number_input(
                label,
                min_value=int(field.get("min_value") or 0),
                max_value=int(field.get("max_value"))
                if field.get("max_value") is not None else None,
                value=number, step=1, key=widget_key, help=help_text)
        elif key in sensitive_keys and kind in ("text", "path"):
            # Sensitive non-env-var field: NEVER echo the configured value.
            # Leaving the field blank keeps the configured value.
            values[key] = st.text_input(
                label, value="", key=widget_key, help=help_text,
                type="password", placeholder="configured - leave blank to keep")
        elif options:
            index = options.index(current) if current in options else 0
            values[key] = st.selectbox(label, options, index=index,
                                       key=widget_key, help=help_text)
        else:
            values[key] = st.text_input(label, value=str(current or ""),
                                        key=widget_key, help=help_text)

    for field in main_fields:
        _render_field(field)
    if advanced_fields:
        with st.expander("Advanced settings", expanded=False):
            for field in advanced_fields:
                _render_field(field)
    return values


def build_entry_from_form(kind: str, identifier: str,
                          schema: list[dict[str, Any]], values: dict,
                          name_value: str = "",
                          current_entry: dict | None = None,
                          sensitive_keys: frozenset[str] | set[str] = frozenset()
                          ) -> tuple[dict | None, list[str]]:
    """Assemble the raw YAML dict of one connection from the form values.

    Returns ``(entry, errors)``. The dict has the YAML shape (``${VAR}``
    for environment references, a parsed column mapping, ints as ints)
    with ``type`` first (``name`` first too, when set). When the current
    entry is the SAME connector type (an edit, not a type switch),
    recognized options the form does not render are carried over
    unchanged (the established Phase 3.3.1 behaviour); unrecognized keys
    are never copied into the new configuration. A sensitive non-env-var
    field left blank keeps its configured value instead of clearing it.
    No write happens here; validation is the caller's job (the page uses
    ``validate_component_config`` and the authoritative save validation).
    """
    entry: dict[str, Any] = {"type": identifier}
    errors: list[str] = []
    current = current_entry if isinstance(current_entry, dict) else {}
    same_type = str(current.get("type", "")) == identifier
    if name_value:
        entry["name"] = str(name_value).strip()

    for field in schema:
        key = field["key"]
        kind = field.get("kind", "text")
        value = values.get(key)
        if kind == "env_var":
            env_name = str(value or "").strip()
            if env_name:
                entry[key] = f"${{{env_name}}}"
        elif kind == "mapping":
            mapping, error = parse_column_mapping_text(value)
            if error:
                errors.append(error)
            elif mapping:
                entry[key] = mapping
        elif kind == "columns":
            columns, error = parse_column_list_text(value)
            if error:
                errors.append(error)
            elif columns:
                entry[key] = columns
        elif kind == "json":
            import json as _json
            text_value = str(value or "").strip()
            if text_value:
                try:
                    parsed_json = _json.loads(text_value)
                except _json.JSONDecodeError as exc:
                    errors.append(
                        f"'{field.get('label', key)}' must be valid JSON "
                        f"(line {exc.lineno}, column {exc.colno}).")
                else:
                    if not isinstance(parsed_json, dict):
                        errors.append(
                            f"'{field.get('label', key)}' must be a JSON "
                            "object.")
                    elif parsed_json:
                        entry[key] = parsed_json
        elif kind == "int":
            text_value = str(value if value is not None else "").strip()
            if text_value:
                try:
                    entry[key] = int(text_value)
                except ValueError:
                    errors.append(f"'{field.get('label', key)}' must be an "
                                  f"integer, got {text_value!r}.")
        elif kind == "bool":
            # Booleans are written when true, or when the saved
            # configuration of the SAME type carries the key explicitly
            # (even as false) - an untouched form never injects new false
            # switches into the YAML, and an existing explicit setting is
            # never silently dropped (Phase 3.3.1).
            if value or (same_type and current.get(key) is not None):
                entry[key] = bool(value)
        else:
            text_value = str(value or "").strip()
            if text_value:
                entry[key] = text_value
            elif key in sensitive_keys and same_type \
                    and current.get(key) is not None:
                # Masked sensitive field left blank: keep the configured
                # value (the form never echoed it back).
                entry[key] = current[key]

    # Recognized options the form does not render survive an edit of the
    # SAME connector type (Phase 3.3.1). Unknown keys are never copied.
    rendered = {field["key"] for field in schema}
    recognized = set()
    metadata = _metadata_entry(kind, identifier)
    if metadata is not None:
        recognized = set(metadata.get("required_options", [])) \
            | set(metadata.get("optional_options", []))
    else:
        recognized = set(rendered)
    if same_type:
        for key, value in current.items():
            if key in {"type", "name"} or key in rendered or key in entry:
                continue                      # form wins
            if key in recognized and key not in entry:
                entry[key] = value

    return entry, errors


# --------------------------------------------------------------------------- #
# Catalog: registered connectors and their advertised capabilities
# --------------------------------------------------------------------------- #


def render_connector_catalog(kind: str) -> None:
    """The registered connectors of one role, from the discovery metadata.

    Name, identifier, version, description and EXACTLY the advertised
    capabilities (with their documented meaning) - nothing is inferred
    beyond the metadata. Documented limitations (e.g. batching) are shown
    as-is so the interface never oversells a connector.
    """
    entries = _metadata_entries(kind)
    if not entries:
        st.info("No connector of this role is registered.")
        return
    for entry in entries:
        title = (f"{entry['display_name']} ({entry['identifier']}) - "
                 f"version {entry['version']}")
        with st.expander(title, expanded=False):
            st.caption(entry["description"])
            capabilities = entry.get("capabilities") or []
            if capabilities:
                descriptions = entry.get("capability_descriptions") or {}
                lines = [f"- **{capability}** - "
                         f"{descriptions.get(capability, '')}".rstrip(" -")
                         for capability in capabilities]
                st.markdown("Capabilities advertised by this connector:\n"
                            + "\n".join(lines))
            else:
                st.caption("This connector advertises no extra capabilities.")
            if entry.get("batch_limitation"):
                st.caption(f"Batching limitation: {entry['batch_limitation']}")
            if kind == "destination":
                modes = entry.get("supported_load_modes") or []
                if modes:
                    labels = [LOAD_MODE_LABELS.get(mode, mode)
                              for mode in modes]
                    st.caption("Load modes: " + "; ".join(labels))
                default_mode = entry.get("default_load_mode")
                if default_mode:
                    st.caption(f"Default load mode: {default_mode}")


# --------------------------------------------------------------------------- #
# Masked summaries (credentials are never rendered)
# --------------------------------------------------------------------------- #


def render_masked_summary(kind: str, entry: dict) -> None:
    """The configured keys of one connection, credential-safe.

    Sources go through the connector's own ``describe_for_display``
    (which never returns a URI); destinations mask the DSN through
    ``etl.mask_dsn``. Nothing here can expose a credential.
    """
    masked = (_mask_source_config(entry) if kind == "source"
              else _mask_target_config(entry))
    if masked:
        st.json(masked)
    else:
        st.caption("No connector-specific settings are configured.")


# --------------------------------------------------------------------------- #
# Bounded, read-only source preview (existing connector contract)
# --------------------------------------------------------------------------- #


def render_bounded_preview(identifier: str, draft_entry: dict,
                           limit: int) -> None:
    """Bounded read-only preview of one source, via its own connector.

    The connector normalizes the configuration exactly like a pipeline
    run does (relative paths, ${VAR} expansion) and returns at most
    ``limit`` records through its existing ``preview`` contract. The page
    never executes a user-supplied query and never writes to the source.
    """
    try:
        connector = registry.get_source_connector(identifier)
        normalized = connector.normalize_config(
            draft_entry, base_dir=_ui_state.active_config_path().parent,
            expand=etl._expand_env)
    except etl.ConfigError as exc:
        st.warning("The source cannot be previewed yet: "
                   f"{sanitize_error(str(exc))}")
        return
    except LookupError:
        st.warning("This source connector is not registered.")
        return
    try:
        frame = connector.preview(normalized, limit=int(limit))
        st.dataframe(frame, hide_index=True)
        st.caption(f"Read-only preview - {len(frame)} record(s) returned, "
                   f"capped at {limit}. Nothing beyond this limit was read "
                   "and nothing was written.")
    except etl.ExtractError as exc:
        st.error(sanitize_error(str(exc)))
    except Exception as exc:                      # noqa: BLE001 (UI boundary)
        st.error(sanitize_error(exc))


# --------------------------------------------------------------------------- #
# Scope helpers (legacy pipeline vs ONE flow of a Multi-Flow project)
# --------------------------------------------------------------------------- #


def _configured_sources(scope_config: dict, flow: str | None = None) -> list[dict]:
    """The configured sources of the ACTIVE scope.

    ``scope_config`` is already flow-scoped (``flow_raw_sections`` returns
    a view shaped like a raw configuration), so the plain reader is
    correct here - the FLOW-AWARE mutators below operate on the real
    document inside ``_save_configuration`` instead.
    """
    return config_service.get_sources(scope_config)


def _configured_targets(scope_config: dict, flow: str | None = None) -> list[dict]:
    """The configured destinations of the ACTIVE scope (flow-scoped view)."""
    return config_service.get_targets(scope_config)


def _destination_list_mode(scope_config: dict, flow: str | None) -> bool:
    pipeline = scope_config.get("pipeline") or {}
    return isinstance(pipeline.get("targets"), list) \
        and bool(pipeline["targets"])


def _source_mutators(flow: str | None) -> tuple[Callable, Callable, Callable]:
    """(add, update, remove) configuration-service mutators for sources."""
    if flow:
        return (lambda doc, entry: config_service.add_flow_source(doc, flow, entry),
                lambda doc, old_name, entry:
                config_service.update_flow_source(doc, flow, old_name, entry),
                lambda doc, old_name:
                config_service.remove_flow_source(doc, flow, old_name))
    return (config_service.add_source, config_service.update_source,
            config_service.remove_source)


def _destination_mutators(flow: str | None) -> tuple[
        Callable, Callable, Callable]:
    """(add, update, remove) mutators for destinations of the scope."""
    if flow:
        return (lambda doc, entry:
                config_service.add_flow_target(doc, flow, entry),
                lambda doc, old_name, entry:
                config_service.update_flow_target(doc, flow, old_name, entry),
                lambda doc, old_name:
                config_service.remove_flow_target(doc, flow, old_name))
    return (config_service.add_target, config_service.update_target,
            config_service.remove_target)


# --------------------------------------------------------------------------- #
# SOURCES role
# --------------------------------------------------------------------------- #


def _source_validation_errors(identifier: str, schema, entry) -> list[str]:
    """The per-connection checks the engine itself runs at config time."""
    try:
        return validate_component_config("source", identifier, entry)
    except UnknownComponentError as exc:
        return [sanitize_error(str(exc))]


def _render_source_manager(source: dict, flow: str | None,
                           key_ns: str) -> None:
    """Inspect, test, preview and edit ONE configured source."""
    name = str(source.get("name", ""))
    identifier = str(source.get("type", ""))
    metadata = _metadata_entry("source", identifier) or {}
    label = metadata.get("display_name") or identifier
    prefix = f"{key_ns}conn_src_edit_{name}_"
    with st.expander(f"{name} - {label}", expanded=False):
        render_masked_summary("source", source)
        schema = _form_schema("source", identifier)
        if schema is None:
            st.warning(f"Connector type '{identifier}' is not registered - "
                       "edit this source directly in the configuration file.")
            return
        required_keys = {field["key"] for field in schema
                         if field.get("required")}
        sensitive_keys = {field["key"] for field in schema
                          if field.get("sensitive")}
        initial = initial_form_values(schema, source, metadata)
        supported_modes = tuple(metadata.get("supported_load_modes") or ())
        values = render_connector_form(schema, initial, prefix,
                                       supported_modes=supported_modes,
                                       required_keys=required_keys,
                                       sensitive_keys=sensitive_keys)

        actions = st.columns([1, 1, 1])
        save_clicked = actions[0].button("Save changes", key=f"{prefix}save")
        test_clicked = False
        if supports_connection_test("source", identifier):
            test_clicked = actions[1].button("Test connection",
                                             key=f"{prefix}test")
        preview_clicked = False
        preview_limit = None
        if supports_source_preview(identifier):
            preview_limit = st.selectbox(
                "Maximum records to preview", PREVIEW_LIMIT_CHOICES,
                index=0, key=f"{prefix}preview_limit",
                help="The preview stops at this limit - it never reads the "
                     "whole source and never accepts a query to execute.")
            preview_clicked = actions[2].button("Preview data (read-only)",
                                                key=f"{prefix}preview")

        add, update, remove = _source_mutators(flow)
        if save_clicked:
            entry, errors = build_entry_from_form(
                "source", identifier, schema, values, name_value=name,
                current_entry=source, sensitive_keys=sensitive_keys)
            if errors:
                st.error("The form could not be converted:\n- "
                         + "\n- ".join(errors))
            else:
                errors = _source_validation_errors(identifier, schema, entry)
                if errors:
                    st.error("The source configuration does not pass "
                             "validation (nothing was saved):\n- "
                             + "\n- ".join(errors))
                else:
                    _save_configuration(
                        lambda doc: update(doc, name, entry),
                        f"Source '{name}' saved.")
        if test_clicked:
            _run_draft_test("source", identifier, schema, values, name,
                            current_entry=source,
                            sensitive_keys=sensitive_keys)
        if preview_clicked:
            entry, errors = build_entry_from_form(
                "source", identifier, schema, values, name_value=name,
                current_entry=source, sensitive_keys=sensitive_keys)
            if errors:
                st.error("The form could not be converted:\n- "
                         + "\n- ".join(errors))
            else:
                render_bounded_preview(identifier, entry,
                                       limit=int(preview_limit or 5))

        if _configured_sources_count(flow) > 1:
            confirm_key = f"{prefix}remove_confirm"
            confirmed = st.checkbox(
                f"Confirm removal of source '{name}'", key=confirm_key,
                help="Removing a source only removes its configuration "
                     "entry - files, tables and records are NOT touched.")
            if st.button("Remove source", key=f"{prefix}remove",
                         disabled=not confirmed, type="primary"):
                _save_configuration(lambda doc: remove(doc, name),
                                    f"Source '{name}' removed.")


def _configured_sources_count(flow: str | None) -> int:
    """Number of configured sources in the ACTIVE scope (removal guard)."""
    try:
        document = config_service.load_document(
            _ui_state.active_config_path())
        if flow:
            return len(config_service.flow_sources(document, flow))
        return len(config_service.get_sources(document))
    except Exception:                            # noqa: BLE001 (UI boundary)
        return 1                                 # be conservative: hide remove


def _run_draft_test(kind: str, identifier: str, schema, values: dict,
                    name_value: str, current_entry: dict | None,
                    sensitive_keys=frozenset()) -> None:
    """Validate and test the DRAFT configuration shown in the form.

    Uses the existing read-only availability helpers (normalize + the
    connector's own ``test_connection``), so a draft can be tested before
    it is saved. Failures are reported sanitized - no credential value is
    ever displayed.
    """
    entry, errors = build_entry_from_form(
        kind, identifier, schema, values, name_value=name_value,
        current_entry=current_entry, sensitive_keys=sensitive_keys)
    if errors:
        st.error("The form could not be converted:\n- " + "\n- ".join(errors))
        return
    try:
        errors = validate_component_config(kind, identifier, entry)
    except UnknownComponentError as exc:
        errors = [sanitize_error(str(exc))]
    if errors:
        st.error("The configuration does not pass validation:\n- "
                 + "\n- ".join(errors))
        return
    if kind == "source":
        _test_source_availability(entry)
    else:
        _test_destination_availability(entry)


def _render_add_source(flow: str | None, key_ns: str) -> None:
    """Metadata-driven 'add a source' form (choices from the registry)."""
    entries = _metadata_entries("source")
    if not entries:
        st.info("No source connector is registered.")
        return
    label_by_id = {entry["identifier"]:
                   f"{entry['display_name']} ({entry['identifier']})"
                   for entry in entries}
    prefix = f"{key_ns}conn_src_add_"
    identifier = st.selectbox(
        "Connector type", sorted(label_by_id),
        format_func=lambda value: label_by_id[value],
        key=f"{prefix}type",
        help="The choices come from the connector registry - a newly "
             "registered connector appears here automatically.")
    metadata = _metadata_entry("source", identifier) or {}
    st.caption(str(metadata.get("description") or ""))
    schema = _form_schema("source", identifier)
    if schema is None:                            # defensive: registry drift
        st.warning("No configuration metadata is available for this "
                   "connector.")
        return
    name_value = st.text_input("Source name *", key=f"{prefix}name",
                               help="Unique name of this source inside the "
                                    "configuration.")
    required_keys = {field["key"] for field in schema if field.get("required")}
    sensitive_keys = {field["key"] for field in schema if field.get("sensitive")}
    values = render_connector_form(schema, initial_form_values(schema, None,
                                                              metadata),
                                   prefix, required_keys=required_keys,
                                   sensitive_keys=sensitive_keys)
    if st.button("Add source", key=f"{prefix}save"):
        entry, errors = build_entry_from_form(
            "source", identifier, schema, values, name_value=name_value)
        if errors:
            st.error("The form could not be converted:\n- "
                     + "\n- ".join(errors))
            return
        errors = _source_validation_errors(identifier, schema, entry)
        if errors:
            st.error("The source configuration does not pass validation "
                     "(nothing was saved):\n- " + "\n- ".join(errors))
            return
        add, _update, _remove = _source_mutators(flow)
        _save_configuration(lambda doc: add(doc, entry),
                            f"Source '{entry.get('name', '')}' added.")


def _render_source_explorers(scope_config: dict, key_ns: str) -> None:
    """The preserved read-only explorers (former Data Sources page).

    One section per registered source connector kind, discovered from the
    connector registry: the same file previews, database and MongoDB
    inspection as before, all strictly read-only.
    """
    view = describe_config(scope_config)
    refresh_clicked = st.button("Refresh metadata",
                                key=f"{key_ns}conn_refresh_metadata")
    st.caption("Metadata is loaded on demand and reused on every rerun; "
               "click Refresh metadata to query the database again.")
    first_section = True
    for type_name, connector_class in SOURCE_CONNECTORS.items():
        renderer = (SOURCE_EXPLORERS.get(connector_class.explorer_kind)
                    if connector_class.explorer_kind else None)
        if renderer is None:
            st.info(f"Source type '{type_name}' has no explorer in this "
                    "phase yet.")
            continue
        if not first_section:
            st.divider()
        first_section = False
        if type_name == "mongodb":
            # Keep the raw configuration available only to the MongoDB
            # explorer's internal validation/normalization path. The
            # rendered view remains credential-safe and contains no URI.
            renderer(view, type_name, force_refresh=refresh_clicked,
                     raw_config=scope_config, key_ns=key_ns)
        else:
            renderer(view, type_name, force_refresh=refresh_clicked,
                     key_ns=key_ns)
    st.caption("This explorer is strictly read-only: it never inserts, "
               "updates or deletes records and never changes any file.")


def _render_sources_role(scope_config: dict, flow: str | None,
                         key_ns: str) -> None:
    """The SOURCES role: catalog, management and the preserved explorers."""
    section_label("REGISTERED SOURCE CONNECTORS")
    st.caption("Discovered from the connector registry (core/discovery) - "
               "never a hardcoded list.")
    render_connector_catalog("source")

    st.divider()
    section_label("CONFIGURED SOURCES")
    st.caption("Forms are generated from each connector's ConfigField "
               "metadata: required fields are marked with *, credential "
               "fields stay in .env, advanced settings live in their "
               "expander.")
    sources = _configured_sources(scope_config, flow)
    if not sources:
        st.info("No source is configured in this scope yet - add one below.")
    for source in sources:
        if not isinstance(source, dict):
            continue
        _render_source_manager(source, flow, key_ns)

    with st.expander("Add a source", expanded=False):
        _render_add_source(flow, key_ns)

    st.divider()
    section_label("EXPLORE CONFIGURED SOURCES")
    _render_source_explorers(scope_config, key_ns)


# --------------------------------------------------------------------------- #
# DESTINATIONS role
# --------------------------------------------------------------------------- #


def _destination_validation_errors(identifier: str, entry) -> list[str]:
    try:
        return validate_component_config("destination", identifier, entry)
    except UnknownComponentError as exc:
        return [sanitize_error(str(exc))]


def _render_destination_manager(target: dict, index: int, flow: str | None,
                                list_mode: bool, key_ns: str) -> None:
    """Inspect, test and edit ONE configured destination."""
    raw_name = str(target.get("name", "") or "")
    display_name = raw_name or f"destination_{index + 1}"
    identifier = str(target.get("type", ""))
    metadata = _metadata_entry("destination", identifier) or {}
    label = metadata.get("display_name") or identifier
    prefix = f"{key_ns}conn_dst_edit_{display_name}_"
    with st.expander(f"{display_name} - {label}", expanded=False):
        render_masked_summary("destination", target)
        schema = _form_schema("destination", identifier)
        if schema is None:
            st.warning(f"Connector type '{identifier}' is not registered - "
                       "edit this destination directly in the "
                       "configuration file.")
            return
        name_value = ""
        if list_mode:
            name_value = st.text_input(
                "Destination name *", value=raw_name, key=f"{prefix}name",
                help="Unique name of this destination (the load fan-out "
                     "addresses destinations by name).")
        else:
            st.caption("Legacy single-destination pipeline: the destination "
                       "is kept in the historical 'target' form (no name "
                       "needed).")
        required_keys = {field["key"] for field in schema
                         if field.get("required")}
        sensitive_keys = {field["key"] for field in schema
                          if field.get("sensitive")}
        initial = initial_form_values(schema, target, metadata)
        supported_modes = tuple(metadata.get("supported_load_modes") or ())
        values = render_connector_form(schema, initial, prefix,
                                       supported_modes=supported_modes,
                                       required_keys=required_keys,
                                       sensitive_keys=sensitive_keys)

        actions = st.columns([1, 1])
        save_clicked = actions[0].button("Save changes", key=f"{prefix}save")
        test_clicked = False
        if supports_connection_test("destination", identifier):
            test_clicked = actions[1].button("Test connection (read-only)",
                                             key=f"{prefix}test")
        else:
            st.caption("This destination connector does not implement a "
                       "connection test - nothing to test before a run.")

        add, update, remove = _destination_mutators(flow)
        if save_clicked:
            entry, errors = build_entry_from_form(
                "destination", identifier, schema, values,
                name_value=name_value, current_entry=target,
                sensitive_keys=sensitive_keys)
            if errors:
                st.error("The form could not be converted:\n- "
                         + "\n- ".join(errors))
            else:
                errors = _destination_validation_errors(identifier, entry)
                if errors:
                    st.error("The destination configuration does not pass "
                             "validation (nothing was saved):\n- "
                             + "\n- ".join(errors))
                else:
                    if list_mode:
                        _save_configuration(
                            lambda doc: update(doc, raw_name, entry),
                            f"Destination '{display_name}' saved.")
                    else:
                        # Legacy single 'target': replace it in place.
                        _save_configuration(
                            lambda doc: config_service.set_target(doc, entry),
                            "Destination saved.")
        if test_clicked:
            _run_draft_test("destination", identifier, schema, values,
                            name_value, current_entry=target,
                            sensitive_keys=sensitive_keys)

        if list_mode:
            confirm_key = f"{prefix}remove_confirm"
            confirmed = st.checkbox(
                f"Confirm removal of destination '{display_name}'",
                key=confirm_key,
                help="Removing a destination only removes its "
                     "configuration entry - files, tables and records are "
                     "NOT touched.")
            if st.button("Remove destination", key=f"{prefix}remove",
                         disabled=not confirmed, type="primary"):
                _save_configuration(lambda doc: remove(doc, raw_name),
                                    f"Destination '{display_name}' removed.")


def _render_add_destination(flow: str | None, key_ns: str) -> None:
    """Metadata-driven 'add a destination' form (registry choices)."""
    entries = _metadata_entries("destination")
    if not entries:
        st.info("No destination connector is registered.")
        return
    label_by_id = {entry["identifier"]:
                   f"{entry['display_name']} ({entry['identifier']})"
                   for entry in entries}
    prefix = f"{key_ns}conn_dst_add_"
    identifier = st.selectbox(
        "Connector type", sorted(label_by_id),
        format_func=lambda value: label_by_id[value],
        key=f"{prefix}type",
        help="The choices come from the connector registry - a newly "
             "registered destination appears here automatically.")
    metadata = _metadata_entry("destination", identifier) or {}
    st.caption(str(metadata.get("description") or ""))
    schema = _form_schema("destination", identifier)
    if schema is None:
        st.warning("No configuration metadata is available for this "
                   "connector.")
        return
    name_value = st.text_input("Destination name *", key=f"{prefix}name",
                               help="Unique name of this destination.")
    required_keys = {field["key"] for field in schema if field.get("required")}
    sensitive_keys = {field["key"] for field in schema if field.get("sensitive")}
    values = render_connector_form(schema, initial_form_values(schema, None,
                                                              metadata),
                                   prefix,
                                   supported_modes=tuple(
                                       metadata.get("supported_load_modes")
                                       or ()),
                                   required_keys=required_keys,
                                   sensitive_keys=sensitive_keys)
    if st.button("Add destination", key=f"{prefix}save"):
        entry, errors = build_entry_from_form(
            "destination", identifier, schema, values,
            name_value=name_value)
        if errors:
            st.error("The form could not be converted:\n- "
                     + "\n- ".join(errors))
            return
        errors = _destination_validation_errors(identifier, entry)
        if errors:
            st.error("The destination configuration does not pass "
                     "validation (nothing was saved):\n- "
                     + "\n- ".join(errors))
            return
        add, _update, _remove = _destination_mutators(flow)
        _save_configuration(lambda doc: add(doc, entry),
                            f"Destination '{entry.get('name', '')}' added.")


def _render_destinations_role(scope_config: dict, flow: str | None,
                              key_ns: str) -> None:
    """The DESTINATIONS role: catalog and management (separate from sources)."""
    section_label("REGISTERED DESTINATION CONNECTORS")
    st.caption("Discovered from the connector registry (core/discovery) - "
               "never a hardcoded list.")
    render_connector_catalog("destination")

    st.divider()
    section_label("CONFIGURED DESTINATIONS")
    st.caption("Forms are generated from each connector's ConfigField "
               "metadata. Connection testing is offered ONLY where the "
               "connector really implements it.")
    list_mode = _destination_list_mode(scope_config, flow)
    targets = _configured_targets(scope_config, flow)
    if not targets:
        st.info("No destination is configured in this scope yet - add one "
                "below.")
    for index, target in enumerate(targets):
        if not isinstance(target, dict):
            continue
        _render_destination_manager(target, index, flow, list_mode, key_ns)

    with st.expander("Add a destination", expanded=False):
        _render_add_destination(flow, key_ns)
    if not list_mode and targets:
        st.caption("Adding a second destination converts this pipeline to "
                   "the multi-destination 'targets' list form.")


# --------------------------------------------------------------------------- #
# Page entry point
# --------------------------------------------------------------------------- #


def render_connections_page() -> None:
    """Connections page: inspect and configure the registered connectors
    of the ACTIVE project - sources and destinations managed separately,
    everything generated from the Phase 3 discovery metadata."""
    page_header("Connections",
                "Inspect and configure the source and destination "
                "connectors of the active project. Every form is generated "
                "from the connector metadata (core/discovery) - required, "
                "optional, sensitive and advanced fields are distinguished "
                "exactly as the metadata declares them.")

    try:
        raw_config = etl.load_config(_ui_state.active_config_path())
    except etl.ConfigError as exc:
        config_read_error(exc)
        st.stop()

    # Phase D: connection identity is (flow, connection) - two flows may
    # reuse one name. Only the SELECTED flow's connections are shown and
    # edited; the mutators address exactly that flow.
    if is_multi_flow(raw_config):
        flow_names = configured_flow_names(raw_config)
        conn_flow = st.selectbox(
            "Flow", flow_names, key=_FLOW_KEY,
            help="Only this flow's configured connections are shown and "
                 "edited - never another flow's.")
        key_ns = f"flow_{conn_flow}_"
        scope_config = flow_raw_sections(raw_config, conn_flow)
    else:
        conn_flow = None
        key_ns = ""
        scope_config = raw_config

    st.caption("Active configuration: "
               f"`{_ui_state.active_config_path().name}`"
               + (f" - flow '{conn_flow}'" if conn_flow else ""))

    role = st.radio(
        "Manage", (ROLE_SOURCES, ROLE_DESTINATIONS), key=_ROLE_KEY,
        horizontal=True,
        help="Sources and destinations are managed separately - each role "
             "has its own catalog, configuration forms and actions.")
    if role == ROLE_SOURCES:
        _render_sources_role(scope_config, conn_flow, key_ns)
    else:
        _render_destinations_role(scope_config, conn_flow, key_ns)
