"""Phase 4.1 tests: the AI Schema Mapping page (Streamlit AppTest).

The REAL page runs against a throwaway config.yaml copy and a throwaway
.env - no network, no SDK, no real API request is possible:

- with AI disabled (the default) the page explains that mapping generation
  is unavailable while the rest of SmartETL (manual mappings included)
  keeps working - and nothing else renders or runs;
- with AI enabled and an eligible provider the page renders the source /
  destination / provider sections, lists every configured destination and
  stays free of emojis;
- rendering and interacting with the page NEVER executes the pipeline
  (etl.run is replaced by a sentinel that fails the test).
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


def _enable_ai(config_file: Path, provider: str = "groq") -> None:
    """Write an enabled AI section into the throwaway config (UI-equivalent)."""
    document = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    document["ai"] = {
        "enabled": True,
        "default_provider": provider,
        "providers": {
            "gemini": {"enabled": False, "model": "", "api_key_env":
                       "GEMINI_API_KEY"},
            provider: {"enabled": True, "model": "llama-3.3-70b",
                       "api_key_env": f"{provider.upper()}_API_KEY"},
            "openrouter": {"enabled": False, "model": "", "api_key_env":
                           "OPENROUTER_API_KEY"},
        },
    }
    config_file.write_text(yaml.safe_dump(document, sort_keys=False),
                           encoding="utf-8")


@pytest.fixture
def ai_env(monkeypatch, tmp_path):
    """Redirect the .env store to a throwaway file (like Phase 4.0 tests)."""
    env_file = tmp_path / ".env"
    env_file.write_text("# throwaway\n", encoding="utf-8")
    import ai.keys as keys
    monkeypatch.setattr(keys, "PROJECT_ROOT", env_file.parent)
    monkeypatch.setattr(keys, "project_env_path",
                        lambda path=None: (Path(path) if path is not None
                                           else env_file.parent / ".env"))
    for var in keys.PROVIDER_ENV_VARS.values():
        monkeypatch.delenv(var, raising=False)
    return env_file


def _run_page(monkeypatch, config_file) -> AppTest:
    import app
    import etl

    def exploding_run(*args, **kwargs):
        raise AssertionError("the mapping page must never execute the "
                             "pipeline")

    monkeypatch.setattr(etl, "run", exploding_run)
    monkeypatch.setattr(app, "CONFIG_PATH", config_file)

    def page_under_test():
        import app as app_module
        app_module.render_ai_schema_mapping_page()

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


def test_page_shows_disabled_banner_by_default(monkeypatch, config_file,
                                               ai_env):
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    text = _visible_text(at)
    assert "AI is DISABLED" in text
    assert "mapping generation is unavailable" in text
    assert "manual column mappings" in text
    # Nothing else is offered while AI is disabled.
    assert "Generate mapping with AI" not in text


def test_page_lists_destinations_and_provider_when_ai_enabled(
        monkeypatch, config_file, ai_env):
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    text = _visible_text(at)
    assert "SOURCE DATASET" in text
    assert "DESTINATION" in text
    assert "AI PROVIDER" in text
    # The legacy destination (unnamed, from config.yaml) is offered.
    dest_boxes = [box for box in at.selectbox
                  if box.label == "Destination to map onto"]
    assert dest_boxes, "the destination selector is missing"
    assert any("dim_clients" in option
               for option in dest_boxes[0].options)
    # The eligible provider is offered; the disabled ones are not.
    provider_boxes = [box for box in at.selectbox
                      if box.label == "Provider for this mapping request"]
    assert provider_boxes, "the provider selector is missing"
    assert provider_boxes[0].options == ["Groq"]  # display name only
    # Nothing is generated before BOTH schemas were loaded on purpose: the
    # request is gated behind an explicit source-profile load and an
    # explicit destination inspection.
    assert "Generate mapping with AI" not in text
    assert "Load source schema" in text
    assert "Inspect destination schema" in text
    # The global AI-disabled banner is gone.
    assert "mapping generation is unavailable" not in text


def test_page_has_no_emoji(monkeypatch, config_file, ai_env):
    import app
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    text = _visible_text(at)
    for chunk in text.split(" "):
        assert not app.contains_emoji(chunk), f"emoji found: {chunk!r}"


def test_ai_disabled_page_never_offers_sample_values(monkeypatch, config_file,
                                                     ai_env):
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    assert "sample values" not in _visible_text(at).lower()
