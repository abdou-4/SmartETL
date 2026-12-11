"""Connector configuration forms: initial values, form-to-dictionary
building, masking of credentials, availability tests and the shared
save-with-backup helper (all saves go through the configuration
service).
"""

from __future__ import annotations

import json
import re
from typing import Any
import streamlit as st
import etl  # noqa: E402  (shared engine - the interface has no second one)
import config_service  # noqa: E402  (shared configuration service)
from connectors import DESTINATION_CONNECTORS, SOURCE_CONNECTORS

from ui.services.display import (  # noqa: F401
    LOAD_MODE_LABELS,
    _env_var_name,
    format_column_list,
    format_column_mapping,
    parse_column_list_text,
    parse_column_mapping_text,
    sanitize_error,
)

import ui.state as _ui_state  # noqa: F401
import ui.services.registry as registry  # noqa: F401

def form_initial_values(connector_class, current_target: dict | None) -> dict:
    """Initial widget values for one connector's configuration form.

    When the current target IS this connector type, the configured values
    prefill the form. When the user switched to another type, only COMPATIBLE
    values are carried over (mode when the new connector supports it, and
    plain identifiers like table/schema when the new connector declares
    them) - nothing invalid survives the switch.
    """
    values: dict[str, Any] = {}
    for field in connector_class.form_fields():
        key = field["key"]
        if field.get("kind") == "mode":
            values[key] = connector_class.default_load_mode
        elif field.get("kind") == "env_var":
            values[key] = ""
        elif field.get("kind") == "json":
            values[key] = json.dumps(field.get("default", {}), indent=2,
                                     ensure_ascii=False)
        elif "default" in field:
            values[key] = field["default"]
        elif field.get("kind") == "bool":
            values[key] = False
        else:
            values[key] = ""
    current = current_target or {}
    same_type = (str(current.get("type", "")) == connector_class.type_name)
    for field in connector_class.form_fields():
        key = field["key"]
        kind = field.get("kind")
        existing = current.get(key)
        if same_type and existing is not None:
            if kind == "env_var":
                values[key] = _env_var_name(existing)
            elif kind == "mapping":
                values[key] = format_column_mapping(existing)
            elif kind == "columns":
                values[key] = format_column_list(existing)
            elif kind == "bool":
                values[key] = bool(existing)
            elif kind == "json":
                values[key] = json.dumps(existing, indent=2,
                                         ensure_ascii=False)
            else:
                values[key] = str(existing)
        elif not same_type and existing is not None:
            # Type switch: carry over only compatible, declared values.
            if key in {"table", "schema"} and \
                    key in {f["key"] for f in connector_class.form_fields()} and \
                    re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",
                                     str(existing)):
                values[key] = str(existing)
            if kind == "mode" and \
                    str(existing) in connector_class.supported_load_modes:
                values[key] = str(existing)
    return values

def build_target_from_form(connector_class, values: dict,
                           current_target: dict | None = None) -> tuple[
        dict | None, list[str]]:
    """Assemble the raw target dict from the form values (no write happens).

    Returns ``(target, errors)``: the dict has the YAML shape (``${VAR}``
    for environment references, a parsed column mapping) and is validated
    afterwards with the connector's own ``validate_config``.

    When ``current_target`` is the SAME connector type (an edit, not a type
    switch), recognized options the form does not render are carried over
    unchanged - saving an existing target never silently removes supported
    settings such as a configured ``column_mapping`` (Phase 3.3.1). Values
    the form DOES render always win, so clearing a field removes it, and
    unrecognized keys are never copied into the new configuration.
    """
    target: dict[str, Any] = {"type": connector_class.type_name}
    errors: list[str] = []
    current = current_target or {}
    for field in connector_class.form_fields():
        key = field["key"]
        kind = field.get("kind")
        value = values.get(key)
        if kind == "env_var":
            name = str(value or "").strip()
            if name:
                target[key] = f"${{{name}}}"
        elif kind == "mapping":
            mapping, error = parse_column_mapping_text(value)
            if error:
                errors.append(error)
            elif mapping:
                target[key] = mapping
        elif kind == "columns":
            columns, error = parse_column_list_text(value)
            if error:
                errors.append(error)
            elif columns:
                target[key] = columns
        elif kind == "json":
            text_value = str(value or "").strip()
            if text_value:
                try:
                    parsed_json = json.loads(text_value)
                except json.JSONDecodeError as exc:
                    errors.append(
                        f"'{field.get('label', key)}' must be valid JSON "
                        f"(line {exc.lineno}, column {exc.colno}).")
                else:
                    if not isinstance(parsed_json, dict):
                        errors.append(
                            f"'{field.get('label', key)}' must be a JSON object.")
                    elif parsed_json:
                        target[key] = parsed_json
        elif kind == "bool":
            # Booleans are written when they are true, or when the saved
            # configuration of the SAME type carries the key explicitly
            # (even as false) - so an untouched form never injects new
            # false switches into the YAML, and an existing explicit
            # setting is never silently dropped (Phase 3.3.1).
            if value or (str(current.get("type", "")) ==
                         connector_class.type_name
                         and current.get(key) is not None):
                target[key] = bool(value)
        elif kind == "int":
            text_value = str(value or "").strip()
            if text_value:
                try:
                    target[key] = int(text_value)
                except ValueError:
                    errors.append(f"'{field.get('label', key)}' must be an "
                                  f"integer, got {text_value!r}.")
        else:
            text_value = str(value or "").strip()
            if text_value:
                target[key] = text_value

    rendered = {field["key"] for field in connector_class.form_fields()}
    recognized = (set(connector_class.required_options)
                  | set(connector_class.optional_options))
    if str(current.get("type", "")) == connector_class.type_name:
        for key, value in current.items():
            if key == "type" or key in rendered or key not in recognized:
                continue                      # form wins; unknown keys never carry
            if key not in target:
                target[key] = value

    if not errors:
        errors.extend(connector_class.validate_config(target))
    return (None if errors else target), errors

DEST_FORM_PREFIX = "dest_"

SRC_NEW_FORM_PREFIX = "src_new_"

SRC_REMOVE_CONFIRM_PREFIX = "src_remove_confirm_"

SRC_SAVE_CONFIRM_PREFIX = "src_save_confirm_"

def _render_connector_fields(fields, initial: dict, prefix: str,
                             supported_modes=()) -> dict:
    """Render the declared fields of one connector; return the values.

    Widget kinds (FORM_FIELD_KINDS): env_var fields hold the NAME of an
    environment variable (the value stays in .env - passwords are never
    typed into the interface); json fields use a multiline editor and are
    parsed as objects; int fields are read as plain text and parsed
    when the configuration is built. Fields declared with ``advanced: True``
    (the safety switches such as ``allow_empty_refresh`` and
    ``create_schema``) are rendered inside an Advanced Settings expander so
    they stay visible and editable without cluttering the everyday form.
    """
    values: dict = {}
    main_fields = [field for field in fields if not field.get("advanced")]
    advanced_fields = [field for field in fields if field.get("advanced")]

    def _render_field(field: dict) -> None:
        key = field["key"]
        kind = field.get("kind", "text")
        label = field.get("label", key)
        help_text = field.get("help", "")
        widget_key = f"{prefix}{key}"
        current = initial.get(key)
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

def _mask_source_config(source: dict) -> dict:
    """Keys shown for one source entry (describe_for_display, no secrets)."""
    connector_class = SOURCE_CONNECTORS.get(str(source.get("type")))
    if connector_class is None:
        return {key: str(value) for key, value in source.items()
                if key not in {"name", "type"}}
    return dict(connector_class().describe_for_display(source))

def _mask_target_config(target: dict) -> dict:
    """Keys shown for one destination entry (Phase 3.7, no secrets).

    Every value is displayed as configured EXCEPT the DSN, which is shown
    masked (the ${VAR} reference or the host part only - never a password).
    """
    rows: dict[str, str] = {}
    for key, value in target.items():
        if key in {"name", "type"}:
            continue
        if key == "dsn":
            rows[key] = etl.mask_dsn(str(value))
        else:
            rows[key] = str(value)
    return rows

def _test_destination_availability(target: dict) -> None:
    """Read-only availability check of one proposed destination (Phase 3.7).

    The destination is NORMALIZED first, exactly like a pipeline run does it
    (relative paths resolved against the configuration file's directory,
    ${VAR} references expanded), then tested through its connector. No data
    is ever written and no credential is displayed.
    """
    connector_class = DESTINATION_CONNECTORS.get(str(target.get("type")))
    if connector_class is None:
        st.error(f"Unknown destination type {target.get('type')!r}.")
        return
    connector = registry.get_destination_connector(str(target.get("type")))
    errors = connector.validate_config(target)
    if errors:
        st.error("The destination configuration does not pass its connector "
                 "validation:\n- " + "\n- ".join(errors))
        return
    try:
        normalized = connector.normalize_config(
            target, base_dir=_ui_state.active_config_path().parent, expand=etl._expand_env)
    except etl.ConfigError as exc:
        st.warning("The destination cannot be tested yet: "
                   f"{sanitize_error(str(exc))} "
                   "(the pipeline validates this again at run time).")
        return
    result = connector.test_connection(normalized)
    if result.get("available"):
        detail = result.get("detail")
        st.success("Destination available."
                   + (f" {detail}" if detail else " No data was written."))
    else:
        st.warning("Destination not available: "
                   f"{sanitize_error(result.get('error'))} "
                   "(the pipeline validates this again at run time).")

def _test_source_availability(source: dict) -> None:
    """Run the source connector's read-only availability check and show it.

    The source is NORMALIZED first (Phase 3.3.1), exactly like a pipeline
    run normalizes it: relative paths are resolved against the
    configuration file's directory and ${VAR} references (for example
    ${MYSQL_DSN} or ${POSTGRES_SOURCE_DSN}) are expanded, so the test
    behaves the same wherever the application was started. No credential
    value is ever displayed.
    """
    connector_class = SOURCE_CONNECTORS.get(str(source.get("type")))
    if connector_class is None:
        st.error(f"Unknown source type {source.get('type')!r}.")
        return
    connector = registry.get_source_connector(str(source.get("type")))
    errors = connector.validate_config(source)
    if errors:
        st.error("The source configuration does not pass its connector "
                 "validation:\n- " + "\n- ".join(errors))
        return
    try:
        normalized = connector.normalize_config(
            source, base_dir=_ui_state.active_config_path().parent, expand=etl._expand_env)
    except etl.ConfigError as exc:
        # Typically an unresolvable ${VAR} reference - the variable name is
        # shown, never any credential.
        st.warning("The source cannot be tested yet: "
                   f"{sanitize_error(str(exc))} "
                   "(the pipeline validates this again at run time).")
        return
    result = connector.test_connection(normalized)
    if result.get("available"):
        detail = result.get("detail")
        st.success("Source available."
                   + (f" {detail}" if detail else " No data was read."))
    else:
        st.warning("Source not available: "
                   f"{sanitize_error(result.get('error'))} "
                   "(the pipeline validates this again at run time).")

def _save_configuration(mutator, success_text: str) -> None:
    """Apply one mutation through the shared service and save atomically.

    The document is freshly loaded from config.yaml, mutated exactly once,
    validated (including connector contracts and environment variables) and
    written atomically after a timestamped backup. NOTHING is executed.
    """
    try:
        document = config_service.load_document(_ui_state.active_config_path())
        mutator(document)
        result = config_service.save_config(document, _ui_state.active_config_path())
    except etl.ConfigError as exc:
        st.error(sanitize_error(str(exc)))
        return
    except OSError as exc:
        st.error(f"The configuration file could not be written: {exc}")
        return
    backup = result.get("backup")
    st.success(f"{success_text} A backup of the previous configuration is at "
               f"`{backup}`." if backup else success_text)
    st.rerun()

def build_source_from_form(connector_class, values: dict,
                           name_value: str,
                           current_source: dict | None = None) -> tuple[
        dict | None, list[str]]:
    """Assemble one raw source dict from the form (name field included).

    When ``current_source`` is given and of the same type (an edit),
    recognized options the form does not render are preserved exactly like
    for a destination (Phase 3.3.1).
    """
    source_name = str(name_value or "").strip()
    target, errors = build_target_from_form(connector_class, values,
                                            current_target=current_source)
    if target is not None:
        target["name"] = source_name
        if not target["name"]:
            errors.append("A source needs a non-empty name.")
        target["type"] = connector_class.type_name
        ordered: dict = {"name": target["name"], "type": target["type"]}
        for key, value in target.items():
            if key not in ("name", "type"):
                ordered[key] = value
        return ordered, errors
    return None, errors
