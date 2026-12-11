"""AI Settings page: global AI switch, provider cards, API keys in
.env, connection tests and the built-in structured-output test.
"""

from __future__ import annotations

import html as _html
from typing import Any
import pandas as pd
import streamlit as st
import etl  # noqa: E402  (shared engine - the interface has no second one)
import config_service  # noqa: E402  (shared configuration service)

from ui.components.widgets import (  # noqa: F401
    config_read_error,
    page_header,
    section_label,
    status_chip,
)

from ui.services.display import (  # noqa: F401
    sanitize_error,
)

import ui.state as _ui_state  # noqa: F401

# The built-in structured-output test payload (AI integration test panel).
# A tiny pydantic schema: the model answer is parsed and validated locally -
# valid-looking JSON that does not match this schema is rejected.
try:
    from pydantic import BaseModel as _AIBaseModel

    class _StructuredTestPayload(_AIBaseModel):
        status: str
        message: str
except ImportError:  # pragma: no cover - pydantic ships with the AI deps
    _StructuredTestPayload = None

# Words for the connection-test categories (no glyphs, no emojis).
_AI_TEST_WORDS = {
    "success": "Connection successful",
    "authentication": "Authentication failed",
    "rate_limit": "Rate limit reached",
    "model_unavailable": "Model unavailable",
    "network": "Network error",
    "timeout": "Timeout",
    "response_error": "Response error",
    "unsupported": "Unsupported capability",
    "disabled": "AI is disabled",
    "config": "Configuration error",
}

_AI_STATUS_WORDS = {"configured": "API key configured",
                    "missing": "API key missing"}

def _ai_service(document) -> Any:
    """An AIService for the CURRENT document state (rebuilt every render)."""
    from ai.service import AIService
    return AIService(config_service.get_ai(document))

def _save_ai_settings(mutator, success_text: str) -> bool:
    """Apply one AI mutation through the shared service and save atomically.

    Exactly like ``_save_configuration``: freshly loaded document, one
    mutation, full engine validation (the pipeline sections are re-checked
    too), timestamped backup, atomic write. Saving NEVER executes anything
    and never touches API keys (keys live in .env, see ai/keys.py).
    """
    try:
        document = config_service.load_document(_ui_state.active_config_path())
        mutator(document)
        result = config_service.save_config(document, _ui_state.active_config_path())
    except etl.ConfigError as exc:
        st.error(sanitize_error(str(exc)))
        return False
    except OSError as exc:
        st.error(f"The configuration file could not be written: {exc}")
        return False
    backup = result.get("backup")
    st.success(f"{success_text} A backup of the previous configuration is "
               f"at `{backup}`." if backup else success_text)
    return True

def _save_provider_key(name: str) -> None:
    """on_click callback: save a provider API key through ai.keys.

    Runs BEFORE the widgets of the next rerun are instantiated, so clearing
    the password widget state here is allowed. The value is never displayed
    or logged; only the outcome word is stored for display.
    """
    from ai import keys as ai_keys
    state_key = f"ai_key_input_{name}"
    value = str(st.session_state.get(state_key, ""))
    if not value.strip():
        st.session_state[f"ai_key_message_{name}"] = (
            "warning",
            "The field is empty - the existing key is kept. Paste a key to "
            "replace it.")
        return
    try:
        ai_keys.set_key(name, value)
    except Exception as exc:    # AIConfigError / AIValidationError
        st.session_state[f"ai_key_message_{name}"] = (
            "error", sanitize_error(str(exc)))
    else:
        st.session_state[state_key] = ""
        st.session_state[f"ai_key_message_{name}"] = (
            "success",
            "API key saved to the project .env file. It is never displayed "
            "or logged.")

def _remove_provider_key(name: str, display: str) -> None:
    """on_click callback: remove a provider API key (confirmation checked)."""
    from ai import keys as ai_keys
    confirm_key = f"ai_key_remove_confirm_{name}"
    if not st.session_state.get(confirm_key, False):
        st.session_state[f"ai_key_message_{name}"] = (
            "warning",
            "Tick the confirmation box first - removal cannot be undone.")
        return
    try:
        ai_keys.remove_key(name)
    except Exception as exc:
        st.session_state[f"ai_key_message_{name}"] = (
            "error", sanitize_error(str(exc)))
    else:
        st.session_state[confirm_key] = False
        st.session_state[f"ai_key_message_{name}"] = (
            "success", f"The {display} API key was removed from .env.")

def _ai_provider_card(name: str, settings: dict, service: Any,
                      test_results: dict) -> None:
    """One provider configuration card (Gemini / Groq / OpenRouter).

    Fields are independent per provider: saving one card never overwrites
    another provider's model settings or API key.
    """
    from ai.providers import PROVIDER_REGISTRY

    provider_class = PROVIDER_REGISTRY[name]
    display = provider_class.display_name
    capabilities = provider_class.capabilities
    status = service.provider_status(name)
    api_key_env = status["api_key_env"]

    enabled_chip = status_chip("success" if status["enabled"] else "pending")
    # An unconfigured API key is NOT a failure - a neutral chip says so
    # honestly (red "failed" is reserved for actual request/test failures).
    key_chip = (status_chip("success") if status["key_configured"]
                else '<span class="etl-chip">API key missing</span>')
    st.markdown(
        f'<div class="etl-card-title">{_html.escape(display)} '
        f'{enabled_chip} {key_chip}</div>',
        unsafe_allow_html=True)
    st.caption(capabilities.description)

    with st.container(border=True):
        st.caption("Provider settings - saved to config.yaml (no secrets "
                   "are stored in YAML).")
        col_enabled, col_model = st.columns([1, 3])
        with col_enabled:
            enabled = st.checkbox(f"Enable {display}",
                                  value=status["enabled"],
                                  key=f"ai_enabled_{name}")
        with col_model:
            model = st.text_input(
                "Model ID",
                value=status["model"],
                placeholder="paste the exact provider model ID",
                key=f"ai_model_{name}",
                help="Configured manually; model discovery (where the "
                     "provider offers it) is optional and never required.")
        if st.button("Save provider settings", key=f"ai_save_{name}"):
            def _mutate(doc):
                config_service.update_provider(
                    doc, name, {"enabled": bool(enabled),
                                "model": str(model).strip()})
            _save_ai_settings(
                _mutate,
                f"{display} settings saved to config.yaml.")

    with st.container(border=True):
        st.caption(f"API key - stored ONLY in the project .env file as "
                   f"`{api_key_env}` (never in config.yaml, never displayed, "
                   f"never logged). An empty field keeps the existing key.")
        st.text("Status: "
                + ("API key configured" if status["key_configured"]
                   else "API key missing"))
        st.text_input(
            "New API key",
            value="",
            type="password",
            key=f"ai_key_input_{name}",
            placeholder="paste a new key (leave empty to keep the "
                        "current one)")
        col_save, col_remove = st.columns([1, 1])
        with col_save:
            st.button("Save API key", key=f"ai_key_save_{name}",
                      on_click=_save_provider_key, args=(name,))
        with col_remove:
            confirm_key = f"ai_key_remove_confirm_{name}"
            st.checkbox(
                "I confirm the removal", key=confirm_key,
                help="Removal deletes the assignment from .env and the "
                     "running environment.")
            st.button("Remove API key",
                      key=f"ai_key_remove_{name}",
                      disabled=not status["key_configured"],
                      on_click=_remove_provider_key,
                      args=(name, display))
        message = st.session_state.get(f"ai_key_message_{name}")
        if message:
            kind, text = message
            if kind == "success":
                st.success(text)
            elif kind == "warning":
                st.warning(text)
            else:
                st.error(text)

    with st.container(border=True):
        st.caption("Connection test - verifies key validity and API "
                   "reachability with a lightweight models endpoint (no "
                   "generation, no source data, no quota consumption).")
        if st.button("Test connection", key=f"ai_test_{name}"):
            if not service.enabled:
                st.error("AI is disabled - enable AI at the top of this "
                         "page before testing a provider connection. No "
                         "request is sent while AI is disabled.")
            elif not status["enabled"]:
                st.warning(f"Enable {display} first - disabled providers "
                           f"are never contacted.")
            else:
                with st.spinner("Testing connection ..."):
                    try:
                        result = service.test_provider(name)
                    except Exception as exc:
                        st.error(sanitize_error(str(exc)))
                        result = None
                if result is not None:
                    test_results[name] = result.as_dict()
                    st.rerun()
        stored = test_results.get(name)
        if stored:
            word = _AI_TEST_WORDS.get(stored["category"],
                                      stored["category"])
            if stored["ok"]:
                st.success(f"Last test: {word}. {stored['detail']}")
            else:
                st.error(f"Last test: {word}. {stored['detail']}")
            if stored.get("duration_ms") is not None:
                st.caption(f"Duration: {stored['duration_ms']} ms")
            if stored.get("used_generation_request"):
                st.caption("This test sent a minimal generation request - "
                           "it may consume usage quota.")

    with st.expander("Model discovery (optional)"):
        if not capabilities.supports_list_models:
            st.caption("This provider does not offer model discovery.")
        else:
            if st.button("List available models", key=f"ai_models_{name}"):
                if not service.enabled:
                    st.error("AI is disabled - enable AI first.")
                elif not status["enabled"] or not status["key_configured"]:
                    st.warning("Model discovery needs the provider enabled "
                               "and an API key configured.")
                else:
                    try:
                        provider = service.get_provider(name)
                        models = provider.list_models()
                    except Exception as exc:
                        st.error(sanitize_error(str(exc)))
                    else:
                        if models:
                            st.dataframe(pd.DataFrame({"model_id": models}),
                                         use_container_width=True,
                                         height=240)
                        else:
                            st.caption("The provider returned no models.")

def render_ai_settings_page() -> None:
    """Phase 4.0: the ONE place to manage the AI system.

    Global switch, default provider, three independent provider cards
    (model, API key in .env, connection test), usage tracking and the
    built-in structured-output integration test. The interface is the
    primary configuration method: no Python or YAML editing is needed for
    any AI task shown here.
    """
    try:
        document = config_service.load_document(_ui_state.active_config_path())
    except etl.ConfigError as exc:
        config_read_error(exc, "before configuring AI")
        st.stop()

    from ai.config import PROVIDER_NAMES as AI_PROVIDER_NAMES
    from ai.providers import PROVIDER_ORDER, PROVIDER_REGISTRY

    ai_settings = config_service.get_ai(document)
    service = _ai_service(document)
    test_results = st.session_state.setdefault("ai_test_results", {})
    page_header(
        "AI Settings",
        f"AI is {'ENABLED' if service.enabled else 'DISABLED'} in the current configuration. "
        f"Provider settings are saved to `{_ui_state.active_config_path().name}` (no secrets); "
        "API keys are stored in the project .env file and are never displayed. "
        "This interface is intended for local, trusted use and is not hardened "
        "for public network exposure.")

    # ---- Global AI control ------------------------------------------------- #
    section_label("GLOBAL AI CONTROL")
    with st.container(border=True):
        availability = service.default_provider_availability()
        if service.enabled:
            if availability.get("ok"):
                st.markdown(
                    f'<div class="etl-card-title">AI is ENABLED '
                    f'{status_chip("success")}</div>',
                    unsafe_allow_html=True)
                st.caption("AI requests are permitted; ETL behaviour is "
                           "unchanged.")
            else:
                # A configured default that became unavailable is a WARNING,
                # never a silent switch to another provider.
                st.markdown(
                    f'<div class="etl-card-title">AI is ENABLED '
                    f'{status_chip("partial_failure")}</div>',
                    unsafe_allow_html=True)
                st.warning(f"The configured default provider is currently "
                           f"unavailable: {availability.get('reason', '')} "
                           f"No other provider is selected automatically - "
                           f"AI requests will fail until you fix or change "
                           f"the default.")
        else:
            st.markdown(
                f'<div class="etl-card-title">AI is DISABLED '
                f'<span class="etl-chip">disabled</span></div>',
                unsafe_allow_html=True)
            st.caption("No AI request leaves this machine: assistants and "
                       "connection tests are unavailable, while the whole "
                       "ETL pipeline, profiling and quality checks keep "
                       "working unchanged.")

        col_toggle, col_provider = st.columns([1, 2])
        with col_toggle:
            enable_ai = st.toggle("Enable AI", value=service.enabled,
                                  key="ai_global_enabled")
        with col_provider:
            # Only providers that are enabled, configured with a model AND
            # hold a key are selectable as the active default.
            eligible = [name for name in AI_PROVIDER_NAMES
                        if service.provider_status(name)
                        ["eligible_as_default"]]
            current_default = service.default_provider_name()
            if eligible:
                selection = st.selectbox(
                    "Default provider",
                    eligible,
                    index=(eligible.index(current_default)
                           if current_default in eligible else 0),
                    format_func=lambda value: PROVIDER_REGISTRY[value].display_name
                    if value in PROVIDER_REGISTRY else value,
                    key="ai_default_provider",
                    help="Only enabled providers with a model and an API "
                         "key can be selected.")
            else:
                selection = None
                st.selectbox("Default provider", [""], disabled=True,
                             index=0, key="ai_default_provider",
                             help="No provider is eligible yet.")
                st.caption("No provider is eligible as default yet: enable "
                           "one below, set its model ID and add its API "
                           "key. The current setting is kept - nothing is "
                           "switched automatically.")

        if st.button("Save global AI settings", key="ai_save_global",
                     type="primary"):
            new_settings = dict(ai_settings)
            new_settings["enabled"] = bool(enable_ai)
            if selection is not None:
                new_settings["default_provider"] = selection
            elif enable_ai and not current_default:
                st.error("Select a default provider before enabling AI - "
                         "requests without an explicit provider are never "
                         "sent.")
            elif enable_ai:
                status = service.provider_status(current_default)
                if not status["enabled"]:
                    st.error(f"The current default provider "
                             f"'{current_default}' is disabled - enable it "
                             f"first or select another one.")
            else:
                new_settings.pop("default_provider", None)
            if selection is not None or not enable_ai:
                def _mutate(doc):
                    config_service.set_ai(doc, new_settings)
                _save_ai_settings(_mutate,
                                  "Global AI settings saved to "
                                  "config.yaml.")

        # Per-provider availability (display-safe: no key material).
        rows = []
        for name in AI_PROVIDER_NAMES:
            status = service.provider_status(name)
            key_word = ("API key configured" if status["key_configured"]
                        else "API key missing")
            rows.append(
                f"- **{PROVIDER_REGISTRY[name].display_name}:** "
                f"{'enabled' if status['enabled'] else 'disabled'} · model "
                f"`{status['model'] or 'not set'}` · {key_word}")
        st.markdown("\n".join(rows))

    # ---- Provider cards ----------------------------------------------------- #
    section_label("PROVIDERS")
    st.caption("Each provider is independent: its own enabled switch, "
               "model ID and API key. Configuring one provider never "
               "overwrites another provider's settings.")
    for name in PROVIDER_ORDER:
        _ai_provider_card(name, ai_settings["providers"].get(name, {}),
                          service, test_results)

    # ---- Usage --------------------------------------------------------------- #
    section_label("AI USAGE")
    st.caption("Metadata only (provider, model, task, tokens, duration, "
               "status) - prompts and source data are never stored. Costs "
               "are not estimated: reliable per-model pricing is not "
               "hardcoded, so token counts are shown instead.")
    summary = service.get_usage()
    metric_columns = st.columns(4)
    metric_columns[0].metric("Total requests", summary["total_requests"])
    metric_columns[1].metric("Successful", summary["successful_requests"])
    metric_columns[2].metric("Failed", summary["failed_requests"])
    metric_columns[3].metric("Total tokens",
                             summary["total_tokens"]
                             if summary["tokens_known"] else "unavailable")

    by_provider_rows = []
    for provider, stats in summary["by_provider"].items():
        by_provider_rows.append({
            "provider": provider,
            "requests": stats["requests"],
            "success": stats["success"],
            "failed": stats["failed"],
            "total tokens": stats["total_tokens"]
            if stats["tokens_known"] else "unavailable",
        })
    if by_provider_rows:
        st.dataframe(pd.DataFrame(by_provider_rows),
                     use_container_width=True, hide_index=True)
    else:
        st.caption("No AI requests recorded in this session yet.")

    with st.expander("Recent request history"):
        recent = service.usage_recent(15)
        if recent:
            st.dataframe(pd.DataFrame(recent), use_container_width=True,
                         hide_index=True, height=260)
        else:
            st.caption("No requests recorded yet.")

    # ---- AI integration test ------------------------------------------------- #
    section_label("AI INTEGRATION TEST")
    st.caption("Runs the built-in structured-output test: the selected "
               "provider is asked to return a small JSON object (status, "
               "message), which is parsed and validated locally against a "
               "pydantic schema. This is an infrastructure test - no source "
               "data is sent and no arbitrary prompts are accepted. The "
               "test CAN consume API quota.")
    eligible = [name for name in PROVIDER_ORDER
                if service.provider_status(name)["eligible_as_default"]]
    if not eligible:
        st.caption("No provider is eligible for the integration test yet: "
                   "enable one, set a model ID and add an API key.")
    panel_provider = st.selectbox(
        "Provider for the integration test", eligible,
        index=0 if eligible else None,
        format_func=lambda value: PROVIDER_REGISTRY[value].display_name,
        key="ai_panel_provider") if eligible else None
    if panel_provider and st.button("Run structured output test",
                                    key="ai_panel_run"):
        if _StructuredTestPayload is None:
            st.error("pydantic is not installed - the structured test "
                     "needs it for local validation.")
        else:
            from ai.prompts.base import STRUCTURED_TEST_TEMPLATE
            from ai.schemas import AIRequest
            system_instructions, user_content = \
                STRUCTURED_TEST_TEMPLATE.format()
            request = AIRequest(
                task_name="structured_test",
                system_instructions=system_instructions,
                user_content=user_content,
                provider=panel_provider,
                timeout=60.0)
            with st.spinner("Sending the built-in test request ..."):
                try:
                    response = service.generate_structured(
                        request, _StructuredTestPayload)
                    payload = {
                        "provider": response.provider,
                        "model": response.model,
                        "duration_ms": response.duration_ms,
                        "validated JSON": response.structured,
                        "input tokens": (response.usage.input_tokens
                                         if response.usage else None),
                        "output tokens": (response.usage.output_tokens
                                          if response.usage else None),
                        "total tokens": (response.usage.total_tokens
                                         if response.usage else None),
                        "finish reason": response.finish_reason,
                    }
                except Exception as exc:
                    st.session_state["ai_panel_result"] = {
                        "ok": False, "error": sanitize_error(str(exc))}
                    st.rerun()
                else:
                    st.session_state["ai_panel_result"] = {
                        "ok": True, "payload": payload}
                    st.rerun()
    panel_result = st.session_state.get("ai_panel_result")
    if panel_result:
        if panel_result["ok"]:
            st.success("Structured test passed: the response was parsed "
                       "and validated locally.")
            st.json(panel_result["payload"])
        else:
            st.error(f"Structured test failed: {panel_result['error']}")
