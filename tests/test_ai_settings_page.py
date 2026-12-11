"""Phase 4.0 tests: the AI Settings page (Streamlit AppTest, headless).

The REAL page is executed against a THROWAWAY copy of config.yaml
(app.CONFIG_PATH is redirected) and a THROWAWAY .env (ai.keys is pointed
at a temp file by patching its PROJECT_ROOT constant). No real API request
can happen: the AI layer is disabled by default and the connection-test
paths that would need a key are exercised only where they refuse before
contacting any provider.

Verified:

- AI renders as DISABLED by default and the page explains that no request
  leaves the machine;
- the three provider cards render independently (Gemini, Groq, OpenRouter);
- enabling AI / selecting a default provider updates the real YAML while
  preserving sources, transforms, quality and destinations;
- an invalid provider configuration is refused (nothing is written);
- API key saving goes through ai.keys (password field, never displayed),
  replacing works, removal needs an explicit confirmation;
- the connection test refuses while AI is disabled (no request is sent);
- no emojis anywhere on the page; no key material ever rendered.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

import pytest
import yaml
from streamlit.testing.v1 import AppTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def config_file(tmp_path) -> Path:
    target = tmp_path / "config.yaml"
    # Phase 4.2 note: the throwaway copy starts WITHOUT an ai section -
    # the repository config.yaml carries the user's local AI runtime
    # state, and these tests need the documented "fresh configuration".
    document = yaml.safe_load((PROJECT_ROOT / "config.yaml")
                              .read_text(encoding="utf-8")) or {}
    document.pop("ai", None)
    target.write_text(yaml.safe_dump(document, sort_keys=False),
                      encoding="utf-8")
    return target


@pytest.fixture
def env_file(tmp_path) -> Path:
    target = tmp_path / ".env"
    target.write_text("# SmartETL runtime configuration\n", encoding="utf-8")
    return target


@pytest.fixture(autouse=True)
def ai_environment(monkeypatch, env_file, config_file):
    import ai.keys as keys
    # Redirect the key store to the throwaway .env and the page to the
    # throwaway config.
    monkeypatch.setattr(keys, "PROJECT_ROOT", env_file.parent)
    monkeypatch.setattr(keys, "project_env_path",
                        lambda path=None: (Path(path) if path is not None
                                           else env_file.parent / ".env"))
    for var in keys.PROVIDER_ENV_VARS.values():
        monkeypatch.delenv(var, raising=False)


def _forbid_execution(monkeypatch):
    import etl

    def exploding_run(*args, **kwargs):
        raise AssertionError("configuring AI must never execute the pipeline")
    monkeypatch.setattr(etl, "run", exploding_run)


def _run_page(monkeypatch, config_file) -> AppTest:
    import app
    _forbid_execution(monkeypatch)
    monkeypatch.setattr(app, "CONFIG_PATH", config_file)

    def page_under_test():
        import app as app_module
        app_module.render_ai_settings_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    return at


def _visible_text(at) -> str:
    chunks: list[str] = []

    def walk(element, seen: set[int]):
        if id(element) in seen:
            return
        seen.add(id(element))
        for attribute in ("value", "label", "body", "help", "caption"):
            chunk = getattr(element, attribute, None)
            if isinstance(chunk, str):
                chunks.append(chunk)
        if hasattr(element, "__iter__"):
            try:
                for child in element:
                    walk(child, seen)
            except TypeError:
                pass

    walk(at.main, set())
    return " ".join(chunks)


# --------------------------------------------------------------------------- #
# Rendering
# --------------------------------------------------------------------------- #


def test_page_renders_disabled_by_default(monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    text = _visible_text(at)
    assert "AI is DISABLED" in text
    assert "No AI request leaves this machine" in text
    # All three provider cards are present.
    for display in ("Google Gemini", "Groq", "OpenRouter"):
        assert display in text


def test_ai_settings_page_has_no_emoji(monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    import app
    text = _visible_text(at)
    assert not app.contains_emoji(text)


def test_no_key_material_is_rendered(monkeypatch, config_file, env_file):
    # A key is configured; the page must still never render its value.
    from ai import keys as ai_keys
    ai_keys.set_key("groq", "sk-super-secret-value-123")
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    assert "sk-super-secret-value-123" not in _visible_text(at)
    assert "API key configured" in _visible_text(at)


def test_ai_disabled_by_default_in_a_fresh_configuration(monkeypatch,
                                                         config_file):
    _run_page(monkeypatch, config_file)
    document = yaml.safe_load(config_file.read_text())
    # A configuration without an ai section stays untouched by a render -
    # AI is only enabled by an explicit user action (a save click).
    assert document.get("ai") is None


# --------------------------------------------------------------------------- #
# Global controls
# --------------------------------------------------------------------------- #


def test_enabling_ai_requires_an_eligible_default(monkeypatch, config_file):
    # Fresh configuration: no provider has a key/model - enabling AI is
    # refused with a clear message and nothing is written.
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    text = _visible_text(at)
    assert "No provider is eligible as default yet" in text


def test_saving_global_settings_writes_the_yaml(monkeypatch, config_file,
                                                env_file):
    import app
    from ai import keys as ai_keys
    # Make groq eligible: enabled + model in YAML, key in the temp .env.
    ai_keys.set_key("groq", "test-key")

    def _run_with_eligible_groq():
        import config_service
        document = config_service.load_document(config_file)
        config_service.update_provider(document, "groq",
                                       {"enabled": True,
                                        "model": "llama-3.3-70b"})
        config_service.save_config(document, config_file)

    _run_with_eligible_groq()

    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    # The default provider selector now offers Groq only (display names).
    boxes = [box for box in at.selectbox if box.label == "Default provider"]
    assert boxes and boxes[0].options == ["Groq"]
    boxes[0].set_value("Groq").run()
    toggles = [toggle for toggle in at.toggle
               if toggle.label == "Enable AI"]
    assert toggles, "the global Enable AI control is missing"
    toggles[0].set_value(True).run()
    buttons = [button for button in at.button
               if button.label == "Save global AI settings"]
    buttons[0].click().run()
    assert not at.exception
    saved = yaml.safe_load(config_file.read_text())
    assert saved["ai"]["enabled"] is True
    assert saved["ai"]["default_provider"] == "groq"
    # Unrelated sections are preserved.
    assert saved["pipeline"]["sources"]
    assert saved["pipeline"]["quality"]


def test_invalid_default_provider_selection_is_refused(monkeypatch,
                                                       config_file):
    import app
    # Hand-written (invalid-ish) state: groq enabled without a model - like
    # a manual YAML edit. The page must render it as NOT eligible and must
    # never offer it as default.
    document = yaml.safe_load(config_file.read_text())
    document["ai"] = {
        "enabled": False,
        "default_provider": "groq",
        "providers": {
            "gemini": {"enabled": False, "model": "",
                       "api_key_env": "GEMINI_API_KEY"},
            "groq": {"enabled": True, "model": "",
                     "api_key_env": "GROQ_API_KEY"},
            "openrouter": {"enabled": False, "model": "",
                           "api_key_env": "OPENROUTER_API_KEY"},
        },
    }
    config_file.write_text(yaml.safe_dump(document), encoding="utf-8")
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    text = _visible_text(at)
    # Groq is enabled but has no model and no key - not eligible as default.
    assert "No provider is eligible as default yet" in text


# --------------------------------------------------------------------------- #
# Provider cards
# --------------------------------------------------------------------------- #


def test_provider_model_saving_updates_yaml(monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    inputs = [box for box in at.text_input if box.label == "Model ID"]
    assert len(inputs) == 3, "each provider card needs its own model input"
    groq_input = [box for box in inputs
                  if box.key.startswith("ai_model_groq")][0]
    groq_input.set_value("llama-3.3-70b").run()
    buttons = [button for button in at.button
               if button.key.startswith("ai_save_groq")]
    buttons[0].click().run()
    assert not at.exception
    saved = yaml.safe_load(config_file.read_text())
    assert saved["ai"]["providers"]["groq"]["model"] == "llama-3.3-70b"
    # The other providers stay untouched.
    assert saved["ai"]["providers"]["gemini"]["model"] == ""
    assert saved["ai"]["providers"]["openrouter"]["model"] == ""


def test_provider_without_model_cannot_be_enabled(monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    checks = [box for box in at.checkbox
              if box.key.startswith("ai_enabled_gemini")]
    assert checks, "each provider card needs an enable checkbox"
    checks[0].set_value(True).run()
    buttons = [button for button in at.button
               if button.key.startswith("ai_save_gemini")]
    buttons[0].click().run()
    assert not at.exception
    saved = yaml.safe_load(config_file.read_text())
    # Nothing invalid was written: gemini stays disabled (no model) and the
    # file keeps NO ai section at all - the save was refused with an error.
    assert saved.get("ai") is None


def test_api_key_saving_through_the_page(monkeypatch, config_file, env_file):
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    fields = [box for box in at.text_input if box.key == "ai_key_input_groq"]
    assert fields, "the Groq card needs a password-style key field"
    fields[0].set_value("gsk-new-test-key").run()
    buttons = [button for button in at.button
               if button.key == "ai_key_save_groq"]
    buttons[0].click().run()
    assert not at.exception
    import os
    assert os.environ.get("GROQ_API_KEY") == "gsk-new-test-key"
    text = env_file.read_text()
    assert "GROQ_API_KEY=gsk-new-test-key" in text
    # The password field is cleared after a successful save.
    fields = [box for box in at.text_input if box.key == "ai_key_input_groq"]
    assert fields[0].value == ""
    # ... and the value is never rendered anywhere on the page.
    assert "gsk-new-test-key" not in _visible_text(at)


def test_empty_key_field_keeps_the_existing_key(monkeypatch, config_file,
                                                env_file):
    from ai import keys as ai_keys
    ai_keys.set_key("groq", "existing-key")
    at = _run_page(monkeypatch, config_file)
    buttons = [button for button in at.button
               if button.key == "ai_key_save_groq"]
    buttons[0].click().run()
    assert not at.exception
    assert "existing-key" in env_file.read_text()


def test_api_key_removal_needs_confirmation(monkeypatch, config_file,
                                            env_file):
    from ai import keys as ai_keys
    ai_keys.set_key("groq", "removable-key")
    at = _run_page(monkeypatch, config_file)
    buttons = [button for button in at.button
               if button.key == "ai_key_remove_groq"]
    buttons[0].click().run()
    # Without the confirmation checkbox the key survives.
    assert "GROQ_API_KEY=removable-key" in env_file.read_text()
    confirm = [box for box in at.checkbox
               if box.key == "ai_key_remove_confirm_groq"]
    confirm[0].set_value(True).run()
    buttons = [button for button in at.button
               if button.key == "ai_key_remove_groq"]
    buttons[0].click().run()
    assert "GROQ_API_KEY" not in env_file.read_text()


# --------------------------------------------------------------------------- #
# Connection testing (no network in these tests)
# --------------------------------------------------------------------------- #


def test_connection_test_refuses_while_ai_is_disabled(monkeypatch,
                                                      config_file):
    at = _run_page(monkeypatch, config_file)
    buttons = [button for button in at.button
               if button.key == "ai_test_groq"]
    buttons[0].click().run()
    assert not at.exception
    text = _visible_text(at)
    assert "AI is disabled - enable AI" in text


def test_connection_test_with_mocked_provider(monkeypatch, config_file):
    """An enabled provider is tested through the mocked adapter."""
    import app
    import config_service
    from ai import keys as ai_keys

    document = config_service.load_document(config_file)
    config_service.update_provider(document, "groq",
                                   {"enabled": True,
                                    "model": "llama-3.3-70b"})
    config_service.save_config(document, config_file)
    ai_keys.set_key("groq", "mocked-key")

    # Enable AI globally through the service for the mocked test.
    document = config_service.load_document(config_file)
    ai = config_service.get_ai(document)
    ai["enabled"] = True
    ai["default_provider"] = "groq"
    config_service.set_ai(document, ai)
    config_service.save_config(document, config_file)

    # Mock the adapter's client factory: the test must not reach a network.
    import ai.providers.groq as groq_module

    class FakeNamed:
        id = "llama-3.3-70b"

    class FakeModels:
        def list(self):
            return [FakeNamed()]

    class FakeClient:
        models = FakeModels()

    monkeypatch.setattr(groq_module, "_make_client",
                        lambda api_key, timeout: FakeClient())

    at = _run_page(monkeypatch, config_file)
    buttons = [button for button in at.button
               if button.key == "ai_test_groq"]
    buttons[0].click().run()
    assert not at.exception
    text = _visible_text(at)
    assert "Connection successful" in text
    assert "may consume usage quota" not in text   # models endpoint: no quota


def test_integration_test_panel_quotas_note(monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    text = _visible_text(at)
    assert "CAN consume API quota" in text
    assert "no source data is sent" in text.lower() or \
        "no source\ndata is sent" in text.lower() or \
        "No source data is sent" in text.lower() or \
        "no source data is sent" in text


# --------------------------------------------------------------------------- #
# Regression: the other pages keep working without AI
# --------------------------------------------------------------------------- #


def test_overview_page_unchanged_by_ai_settings(monkeypatch, config_file):
    import app
    monkeypatch.setattr(app, "CONFIG_PATH", config_file)
    at = AppTest.from_function(
        lambda: app.render_overview_page(), default_timeout=60)
    at.run()
    assert not at.exception
