"""Phase 4.2 tests: the AI Transformation Assistant page (Streamlit AppTest).

The REAL page runs against a throwaway config.yaml copy and a throwaway
.env - no network, no SDK, no real API request is possible:

- with AI disabled (the default) the page explains that transformation
  recommendations are unavailable while the rest of SmartETL (manual
  transformation editing included) keeps working - and nothing else
  renders or runs;
- with AI enabled and an eligible provider the page renders the dataset /
  destination / provider / registry sections and stays free of emojis;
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
    shutil.copy(PROJECT_ROOT / "config.yaml", target)
    # The sample CSV source lives next to the configuration file; the
    # workflow tests load the CSV source through the real profiling
    # engine.
    shutil.copy(PROJECT_ROOT / "clients.csv", tmp_path / "clients.csv")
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


def _disable_ai(config_file: Path) -> None:
    """Turn the global AI switch off in the throwaway config."""
    document = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    document.setdefault("ai", {})["enabled"] = False
    config_file.write_text(yaml.safe_dump(document, sort_keys=False),
                           encoding="utf-8")


def _run_page(monkeypatch, config_file) -> AppTest:
    import app
    import etl

    def exploding_run(*args, **kwargs):
        raise AssertionError("the transformation page must never execute "
                             "the pipeline")

    monkeypatch.setattr(etl, "run", exploding_run)
    monkeypatch.setattr(app, "CONFIG_PATH", config_file)

    def page_under_test():
        import app as app_module
        app_module.render_ai_transformation_page()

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
    _disable_ai(config_file)
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    text = _visible_text(at)
    assert "AI is DISABLED" in text
    assert "transformation recommendations are unavailable" in text
    assert "manual transformation editor" in text
    # Nothing else is offered while AI is disabled.
    assert "Generate recommendations with AI" not in text
    assert "DRY-RUN PREVIEW" not in text


def test_page_lists_sections_and_registry_when_ai_enabled(
        monkeypatch, config_file, ai_env):
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    text = _visible_text(at)
    assert "SOURCE DATASET" in text
    assert "DESTINATION (OPTIONAL)" in text
    assert "AI PROVIDER" in text
    assert "INFORMATION SENT TO THE PROVIDER" in text
    # The REAL registry is shown (read from the engine, not hardcoded).
    assert "select_columns" in text and "deduplicate" in text
    # The legacy destination (unnamed, from config.yaml) is offered.
    dest_boxes = [box for box in at.selectbox
                  if box.label and "Destination" in box.label]
    assert dest_boxes, "the destination selector is missing"
    assert any("dim_clients" in option for option in dest_boxes[0].options)
    # Nothing is generated before the dataset profile was loaded on
    # purpose: the request is gated behind an explicit load.
    assert "Generate recommendations with AI" not in text
    assert "Load dataset profile" in text
    # The global AI-disabled banner is gone.
    assert "transformation recommendations are unavailable" not in text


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
    _disable_ai(config_file)
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    assert "sample values" not in _visible_text(at).lower()


def test_page_lists_the_existing_transformation_steps(monkeypatch,
                                                      config_file, ai_env):
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    text = _visible_text(at)
    # The config.yaml pipeline applies five steps - the page shows them.
    assert "5 transformation step(s)" in text


# --------------------------------------------------------------------------- #
# End-to-end page workflow with a MOCKED AI service
# --------------------------------------------------------------------------- #


def _mocked_assistant_service(monkeypatch, proposal_dict):
    """Replace the page's AI service with a deterministic fake."""
    import app
    from ai.schemas import AIResponse
    from ai.transformation.schemas import TransformationProposal

    class FakeAIService:
        enabled = True

        def __init__(self, settings):
            self.settings = settings

        def provider_status(self, name):
            return {"name": name, "enabled": True, "model": "llama-3.3-70b",
                    "api_key_env": "GROQ_API_KEY", "key_configured": True,
                    "eligible_as_default": True,
                    "structured_mode": "json_prompting"}

        def provider_settings(self, name):
            return {"enabled": True, "model": "llama-3.3-70b",
                    "api_key_env": "GROQ_API_KEY"}

        def generate_structured(self, request, schema):
            proposal = TransformationProposal.model_validate(proposal_dict)
            return AIResponse(provider="groq", model="llama-3.3-70b",
                              text='{"recommendations": []}',
                              structured=proposal, usage=None,
                              duration_ms=9.0)

    monkeypatch.setattr(app, "_ai_service",
                        lambda document: FakeAIService(document.get("ai")))


def test_page_full_workflow_generate_approve_save(monkeypatch, config_file,
                                                  ai_env):
    """Load the CSV source profile, generate with a MOCKED AI service,
    approve one recommendation, validate and save the list; the saved
    config passes the engine validation and keeps everything else."""
    original_source_names = [source["name"] for source in
                             yaml.safe_load(config_file.read_text(
                                 encoding="utf-8"))["pipeline"]["sources"]]
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    _mocked_assistant_service(monkeypatch, {
        "recommendations": [
            {"column": "email", "transformation": "trim",
             "parameters": {"columns": ["email"]},
             "reason": "The profile detected leading or trailing "
                       "whitespace.",
             "expected_benefit": "Standardized emails.",
             "risks": [], "confidence": 0.97},
            {"column": "email", "transformation": "upper",
             "parameters": {"columns": ["email"]},
             "reason": "Invented transformation - must be rejected by the "
                       "deterministic validation.",
             "expected_benefit": "", "risks": [], "confidence": 0.9},
        ],
        "warnings": []})
    at = _run_page(monkeypatch, config_file)
    assert not at.exception

    # Select the CSV source and load its profile (real profiling engine,
    # CSV only - no MySQL connection is attempted for a scoped load).
    dataset_boxes = [box for box in at.selectbox
                     if box.label == "Dataset the recommendations should "
                                     "analyze"]
    assert dataset_boxes, "the dataset selector is missing"
    csv_index = [i for i, option in enumerate(dataset_boxes[0].options)
                 if "clients_csv" in option][0]
    dataset_boxes[0].set_value(csv_index).run()
    buttons = [button for button in at.button
               if button.key == "ata_load_source"]
    buttons[0].click().run()
    assert not at.exception
    text = _visible_text(at)
    assert "Generate recommendations with AI" in text

    # Generate (mocked service, no network).
    buttons = [button for button in at.button
               if button.key == "ata_generate"]
    buttons[0].click().run()
    assert not at.exception
    text = _visible_text(at)
    # The valid recommendation is displayed; the invented 'upper' was
    # rejected by the deterministic validation before display.
    assert "trim" in text
    assert "upper" not in text or "Unknown transformation" in text

    # Approve the trim recommendation.
    radios = [radio for radio in at.radio
              if radio.key == "ata_approval_1"]
    assert radios, "the recommendation approval control is missing"
    radios[0].set_value("Approved").run()

    # Validate the full list.
    buttons = [button for button in at.button
               if button.key == "ata_validate_final"]
    buttons[0].click().run()
    assert not at.exception
    text = _visible_text(at)
    assert "passed the deterministic validation" in text

    # Confirm and save.
    checks = [check for check in at.checkbox if check.key == "ata_save_confirm"]
    checks[0].set_value(True).run()
    buttons = [button for button in at.button if button.key == "ata_save"]
    buttons[0].click().run()
    assert not at.exception
    text = _visible_text(at)
    assert "was saved to config.yaml" in text

    # The saved file: 6 steps, the appended trim on email, engine-valid.
    import etl as etl_module
    saved = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    steps = saved["pipeline"]["transforms"]
    assert len(steps) == 6
    assert steps[-1] == {"step": "trim", "columns": ["email"]}
    validated = etl_module.validate_config(
        etl_module.load_config(config_file), config_file)
    assert validated["pipeline"]["transforms"][-1] == \
        {"step": "trim", "columns": ["email"]}
    # Everything else is preserved (sources, destination, quality, ai).
    assert [source["name"] for source in saved["pipeline"]["sources"]] == \
        original_source_names
    assert saved["pipeline"]["target"]["table"] == "dim_clients"
    assert saved["pipeline"]["quality"]["checks"]
    assert saved["ai"]["enabled"] is True
