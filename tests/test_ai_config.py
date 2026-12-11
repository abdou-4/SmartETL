"""Phase 4.0 tests: the AI configuration section (``ai:`` in config.yaml).

All checks run WITHOUT any network access and WITHOUT API keys:

- an existing configuration WITHOUT an ``ai`` section stays valid
  (regression: the ETL engine must not care about AI);
- a present section is structurally validated (provider names, model
  fields, API key references, unknown keys, disabled defaults);
- the shared configuration service preserves unrelated YAML sections when
  AI settings are saved through it.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
import yaml  # noqa: E402
import config_service  # noqa: E402
from ai.config import (API_KEY_ENV_VARS, PROVIDER_NAMES,
                       normalize_ai_section, validate_ai_section)  # noqa: E402
from connectors.base import ConfigError  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- #
# Section validation
# --------------------------------------------------------------------------- #


def test_absent_ai_section_is_valid():
    assert validate_ai_section(None) == []
    assert validate_ai_section({}) == []


def test_non_mapping_ai_section_is_rejected():
    assert validate_ai_section("yes") != []
    errors = validate_ai_section(["gemini"])
    assert any("must be a mapping" in line for line in errors)


def test_valid_ai_section_passes():
    section = {
        "enabled": True,
        "default_provider": "gemini",
        "providers": {
            "gemini": {"enabled": True, "model": "gemini-2.0-flash",
                       "api_key_env": "GEMINI_API_KEY"},
            "groq": {"enabled": False, "model": "", "api_key_env": "GROQ_API_KEY"},
            "openrouter": {"enabled": False, "model": "",
                           "api_key_env": "OPENROUTER_API_KEY"},
        },
    }
    assert validate_ai_section(section) == []


def test_unknown_provider_is_rejected():
    section = {"enabled": False, "default_provider": "cohere",
               "providers": {}}
    errors = validate_ai_section(section)
    assert any("default_provider" in line for line in errors)


def test_unknown_provider_entry_is_rejected():
    section = {"enabled": False, "default_provider": "gemini",
               "providers": {"cohere": {"enabled": True}}}
    errors = validate_ai_section(section)
    assert any("unknown provider" in line for line in errors)


def test_enabled_provider_requires_model():
    section = {"enabled": False, "default_provider": "gemini",
               "providers": {"gemini": {"enabled": True, "model": "",
                                        "api_key_env": "GEMINI_API_KEY"}}}
    errors = validate_ai_section(section)
    assert any("'ai.providers.gemini.model' is required" in line
               for line in errors)


def test_enabled_provider_requires_api_key_env():
    section = {"enabled": False, "default_provider": "gemini",
               "providers": {"gemini": {"enabled": True,
                                        "model": "gemini-2.0-flash"}}}
    errors = validate_ai_section(section)
    assert any("api_key_env' is required" in line for line in errors)


def test_disabled_provider_may_have_an_empty_model():
    section = {"enabled": False, "default_provider": "gemini",
               "providers": {"gemini": {"enabled": False, "model": "",
                                        "api_key_env": "GEMINI_API_KEY"}}}
    assert validate_ai_section(section) == []


def test_bad_boolean_and_bad_api_key_env_are_rejected():
    section = {"enabled": "yes", "default_provider": "gemini",
               "providers": {"gemini": {"enabled": 1, "model": "m",
                                        "api_key_env": ""}}}
    errors = validate_ai_section(section)
    assert any("'ai.enabled'" in line for line in errors)
    assert any("gemini.enabled" in line for line in errors)
    assert any("api_key_env" in line for line in errors)


def test_unknown_section_and_entry_keys_are_rejected():
    section = {"enabled": False, "default_provider": "gemini",
               "providers": {}, "temperature": 0.5}
    errors = validate_ai_section(section)
    assert any("unknown option 'temperature'" in line for line in errors)

    section2 = {"enabled": False, "default_provider": "gemini",
                "providers": {"gemini": {"enabled": False, "model": "m",
                                         "api_key_env": "GEMINI_API_KEY",
                                         "temperature": 0.5}}}
    errors2 = validate_ai_section(section2)
    assert any("unknown option 'temperature'" in line for line in errors2)


def test_disabled_provider_may_be_the_structural_default():
    # A provider that is disabled (or has no key yet) MAY remain the
    # configured default: that is a runtime/UI concern, not a YAML error.
    # The service refuses requests through an unusable default and never
    # silently switches providers.
    section = {"enabled": False, "default_provider": "groq",
               "providers": {"groq": {"enabled": False, "model": "",
                                      "api_key_env": "GROQ_API_KEY"}}}
    assert validate_ai_section(section) == []


def test_normalize_fills_defaults():
    merged = normalize_ai_section({"enabled": True})
    assert merged["enabled"] is True
    assert merged["default_provider"] == "gemini"
    for name in PROVIDER_NAMES:
        entry = merged["providers"][name]
        assert entry["enabled"] is False
        assert entry["api_key_env"] == API_KEY_ENV_VARS[name]


def test_environment_variable_names_are_fixed():
    # The AI layer reads exactly these variables - nothing else.
    assert API_KEY_ENV_VARS == {"gemini": "GEMINI_API_KEY",
                                "groq": "GROQ_API_KEY",
                                "openrouter": "OPENROUTER_API_KEY"}


# --------------------------------------------------------------------------- #
# Engine integration (etl.validate_config)
# --------------------------------------------------------------------------- #


def test_existing_config_without_ai_section_stays_valid(tmp_path):
    """A configuration WITHOUT an ai section passes engine validation.

    Phase 4.2 note: the repository config.yaml carries the user's local
    AI runtime state, so this test builds its own ai-less copy instead
    of depending on that mutable file.
    """
    import yaml

    target = tmp_path / "config.yaml"
    document = yaml.safe_load(
        (PROJECT_ROOT / "config.yaml").read_text(encoding="utf-8")) or {}
    document.pop("ai", None)
    target.write_text(yaml.safe_dump(document, sort_keys=False),
                      encoding="utf-8")
    config = etl.load_config(target)
    assert "ai" not in config or config.get("ai") is None
    etl.validate_config(config, target)  # must not raise


def test_invalid_ai_section_rejected_by_engine():
    config = etl.load_config(PROJECT_ROOT / "config.yaml")
    config["ai"] = {"enabled": False, "default_provider": "cohere",
                    "providers": {}}
    with pytest.raises(ConfigError) as excinfo:
        etl.validate_config(config, PROJECT_ROOT / "config.yaml")
    assert "default_provider" in str(excinfo.value)


def test_valid_ai_section_accepted_by_engine():
    config = etl.load_config(PROJECT_ROOT / "config.yaml")
    config["ai"] = {
        "enabled": False,
        "default_provider": "gemini",
        "providers": {
            "gemini": {"enabled": True, "model": "gemini-2.0-flash",
                       "api_key_env": "GEMINI_API_KEY"},
            "groq": {"enabled": False, "model": "", "api_key_env": "GROQ_API_KEY"},
            "openrouter": {"enabled": False, "model": "",
                           "api_key_env": "OPENROUTER_API_KEY"},
        },
    }
    normalized = etl.validate_config(config, PROJECT_ROOT / "config.yaml")
    assert normalized["ai"]["default_provider"] == "gemini"


def test_non_mapping_ai_section_rejected_by_engine():
    config = etl.load_config(PROJECT_ROOT / "config.yaml")
    config["ai"] = 42
    with pytest.raises(ConfigError):
        etl.validate_config(config, PROJECT_ROOT / "config.yaml")


# --------------------------------------------------------------------------- #
# Shared configuration service
# --------------------------------------------------------------------------- #


@pytest.fixture
def document(tmp_path):
    target = tmp_path / "config.yaml"
    # Phase 4.2 note: strip the ai section so the tests exercise the
    # service on a configuration WITHOUT one (their documented intent) -
    # the repository config.yaml carries the user's local AI state.
    document = yaml.safe_load(
        (PROJECT_ROOT / "config.yaml").read_text(encoding="utf-8")) or {}
    document.pop("ai", None)
    target.write_text(yaml.safe_dump(document, sort_keys=False),
                      encoding="utf-8")
    return config_service.load_document(target)


def test_get_ai_returns_defaults_without_a_section(document):
    ai = config_service.get_ai(document)
    assert ai["enabled"] is False
    for name in PROVIDER_NAMES:
        assert name in ai["providers"]


def test_set_ai_preserves_unrelated_sections(document):
    sources_before = config_service.get_sources(document)
    target_before = config_service.get_target(document)
    ai = {
        "enabled": True,
        "default_provider": "openrouter",
        "providers": {
            "gemini": {"enabled": False, "model": "", "api_key_env": "GEMINI_API_KEY"},
            "groq": {"enabled": False, "model": "", "api_key_env": "GROQ_API_KEY"},
            "openrouter": {"enabled": True, "model": "openai/gpt-4o-mini",
                           "api_key_env": "OPENROUTER_API_KEY"},
        },
    }
    config_service.set_ai(document, ai)
    assert config_service.get_sources(document) == sources_before
    assert config_service.get_target(document) == target_before
    assert config_service.get_ai(document)["default_provider"] == "openrouter"
    assert config_service.get_ai(document)["enabled"] is True


def test_set_ai_never_accepts_key_material():
    # Keys live in .env - the YAML structure has no field for them at all.
    ai = {
        "enabled": False,
        "default_provider": "gemini",
        "providers": {"gemini": {"enabled": True, "model": "m",
                                 "api_key_env": "GEMINI_API_KEY",
                                 "api_key": "sk-super-secret"}},
    }
    document = config_service.load_document(PROJECT_ROOT / "config.yaml")
    with pytest.raises(ConfigError):
        config_service.set_ai(document, ai)


def test_update_provider_touches_only_one_provider(document):
    config_service.update_provider(document, "groq",
                                   {"enabled": True, "model": "llama-3.3-70b"})
    ai = config_service.get_ai(document)
    assert ai["providers"]["groq"]["enabled"] is True
    assert ai["providers"]["groq"]["model"] == "llama-3.3-70b"
    # The other two providers are untouched.
    assert ai["providers"]["gemini"]["enabled"] is False
    assert ai["providers"]["openrouter"]["enabled"] is False


def test_update_provider_rejects_unknown_names(document):
    with pytest.raises(ConfigError):
        config_service.update_provider(document, "cohere", {"enabled": True})


def test_save_through_service_validates_ai(tmp_path):
    target = tmp_path / "config.yaml"
    import yaml

    document_data = yaml.safe_load(
        (PROJECT_ROOT / "config.yaml").read_text(encoding="utf-8")) or {}
    document_data.pop("ai", None)
    target.write_text(yaml.safe_dump(document_data, sort_keys=False),
                      encoding="utf-8")
    document = config_service.load_document(target)
    with pytest.raises(ConfigError):
        config_service.update_provider(document, "groq",
                                       {"enabled": True, "model": ""})
    assert "ai" not in pyyaml_safe_load(target)


def pyyaml_safe_load(path):
    import yaml
    return yaml.safe_load(path.read_text()) or {}


def test_saved_ai_section_round_trips_with_defaults(tmp_path):
    target = tmp_path / "config.yaml"
    target.write_bytes((PROJECT_ROOT / "config.yaml").read_bytes())
    document = config_service.load_document(target)
    config_service.update_provider(
        document, "gemini",
        {"enabled": True, "model": "gemini-2.0-flash"})
    config_service.save_config(document, target)
    reloaded = config_service.load_document(target)
    ai = config_service.get_ai(reloaded)
    assert ai["providers"]["gemini"]["model"] == "gemini-2.0-flash"
    assert ai["providers"]["gemini"]["api_key_env"] == "GEMINI_API_KEY"
    # The engine accepts the saved file.
    normalized = etl.load_config(target)
    assert normalized["ai"]["providers"]["gemini"]["enabled"] is True
