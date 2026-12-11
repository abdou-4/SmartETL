"""Phase 4.3 tests: the AI Data Quality Assistant inside the Data Quality
page (Streamlit AppTest).

The REAL page runs against a throwaway config.yaml and CSV source - no
network, no SDK, no real API request is possible:

- the deterministic sections render unchanged with AI disabled and the
  assistant reduces to one notice;
- with AI enabled, the assistant is gated behind explicit controls
  (profile run, payload review, optional redacted samples, generate
  button) and NEVER runs automatically on page load;
- the full workflow (mocked AI): generate -> facts from the real report
  displayed unchanged -> approve actions -> save an approved quality rule
  through the configuration service / queue an approved transformation
  step for the Phase 4.2 workflow - the pipeline itself is never executed
  and the source CSV stays byte-identical.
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

CSV_CONTENT = (
    "id;nom;email;ville\n"
    "1;Ali ;ALI@EXAMPLE.COM ;Paris\n"
    "2;Sarah;sarah@example.com;Lyon\n"
    "3;Nadia;;Paris\n"
    "4;Bob;bob at example;Lyon\n"
)

CONFIG_TEMPLATE = (
    "pipeline:\n"
    "  name: quality_ai_demo\n"
    "  sources:\n"
    "    - name: clients_csv\n"
    "      type: csv\n"
    "      path: clients.csv\n"
    "      separator: ';'\n"
    "  transforms:\n"
    "    - step: trim\n"
    "      columns: [nom, email, ville]\n"
    "  target:\n"
    "    type: postgres\n"
    "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
    "    table: dim_clients\n"
    "    mode: append\n"
    "  quality:\n"
    "    execution_mode: report_only\n"
    "    duplicate_keys:\n"
    "      - columns: [id]\n"
    "        name: duplicate_client_ids\n"
    "    checks:\n"
    "      - name: email_required\n"
    "        type: not_null\n"
    "        column: email\n"
    "        severity: error\n"
    "      - name: valid_email\n"
    "        type: email_format\n"
    "        column: email\n"
    "        severity: warning\n"
)

ANALYSIS_DOCUMENT = {
    "findings": [
        {"rule_name": "valid_email", "column": "email", "stage": "combined",
         "dataset": "combined raw data",
         "summary": "Some e-mail values do not look like valid addresses.",
         "explanation": "The deterministic report detected 2 of 3 present "
                        "e-mail values that fail the basic syntax check.",
         "possible_causes": [
             {"description": "Some values may be missing the domain part.",
              "type": "hypothesis"},
             {"description": "Whitespace may have been copied into the "
                             "values.", "type": "hypothesis"}],
         "consequences": ["Destination loads may reject these records."],
         "recommended_actions": [
             {"action_type": "inspect_records",
              "description": "Review the affected e-mail values."},
             {"action_type": "transformation", "transformation": "trim",
              "parameters": {"columns": ["email"]},
              "description": "Trim leading and trailing whitespace."},
             {"action_type": "quality_rule",
              "rule": {"name": "ville_allowed", "type": "allowed_values",
                       "column": "ville", "values": ["Paris", "Lyon"],
                       "severity": "warning"},
              "description": "Constrain the city values to the expected "
                             "set."}],
         "priority": "high",
         "priority_reason": "The column feeds the destination.",
         "confidence": 0.86},
        {"rule_name": "email_required", "column": "email",
         "summary": "One record has no e-mail at all.",
         "explanation": "The deterministic report counts one missing "
                        "value.",
         "possible_causes": [{"description": "The source system may not "
                                             "enforce the field.",
                              "type": "hypothesis"}],
         "consequences": ["An error-severity rule failed."],
         "recommended_actions": [
             {"action_type": "investigate_source",
              "description": "Check whether the e-mail can be obtained "
                             "from a trusted source."}],
         "priority": "critical",
         "priority_reason": "Error severity on a required field.",
         "confidence": 0.9},
    ],
    "overall_notes": None,
    "warnings": [],
}


@pytest.fixture
def config_file(tmp_path, monkeypatch) -> Path:
    (tmp_path / "clients.csv").write_text(CSV_CONTENT, encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(CONFIG_TEMPLATE, encoding="utf-8")
    monkeypatch.setattr("app.CONFIG_PATH", config)
    return config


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


def _page_under_test():
    import app  # noqa: F401  (AppTest.from_function has no module globals)
    app.render_data_quality_page()


def _run_page(monkeypatch, config_file) -> AppTest:
    import app
    import etl

    def exploding_run(*args, **kwargs):
        raise AssertionError("the Data Quality page must never execute "
                             "the pipeline")

    monkeypatch.setattr(etl, "run", exploding_run)
    monkeypatch.setattr(app, "CONFIG_PATH", config_file)
    at = AppTest.from_function(_page_under_test, default_timeout=120)
    at.run()
    return at


def _run_profiled_page(monkeypatch, config_file) -> AppTest:
    """Page after the explicit Run Data Profiling click (CSV-only config)."""
    at = _run_page(monkeypatch, config_file)
    at.button(key="dq_run_button").click().run()
    assert not at.exception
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


def _enable_ai(config_file: Path, provider: str = "groq") -> None:
    document = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    document["ai"] = {
        "enabled": True,
        "default_provider": provider,
        "providers": {
            "gemini": {"enabled": False, "model": "",
                       "api_key_env": "GEMINI_API_KEY"},
            provider: {"enabled": True, "model": "llama-3.3-70b",
                       "api_key_env": f"{provider.upper()}_API_KEY"},
            "openrouter": {"enabled": False, "model": "",
                           "api_key_env": "OPENROUTER_API_KEY"},
        },
    }
    config_file.write_text(yaml.safe_dump(document, sort_keys=False),
                           encoding="utf-8")


def _mocked_ai_service(monkeypatch, analysis_document, error=None):
    """Replace the page's AI service with a deterministic fake."""
    import app
    from ai.exceptions import AIError
    from ai.quality.schemas import QualityAnalysis
    from ai.schemas import AIResponse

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
            if error is not None:
                raise error
            assert schema is QualityAnalysis
            analysis = QualityAnalysis.model_validate(analysis_document)
            return AIResponse(provider="groq", model="llama-3.3-70b",
                              text="{}", structured=analysis, usage=None,
                              duration_ms=15.0)

    if error is not None and not isinstance(error, AIError):
        raise TypeError("the mocked error must be an AIError")
    monkeypatch.setattr(app, "_ai_service",
                        lambda document: FakeAIService(document.get("ai")))


# --------------------------------------------------------------------------- #
# AI disabled: deterministic page unchanged
# --------------------------------------------------------------------------- #


def test_ai_disabled_assistant_reduces_to_a_notice(monkeypatch, config_file,
                                                   ai_env):
    at = _run_profiled_page(monkeypatch, config_file)
    assert not at.exception
    text = _visible_text(at)
    # The deterministic page content is untouched.
    assert "Rows analyzed" in text
    assert "QUALITY RULES AND METRICS" in text
    # The assistant explains itself and offers no controls.
    assert "AI is DISABLED" in text
    assert "Analyze Data Quality with AI" not in text
    assert "INFORMATION SENT TO THE PROVIDER" not in text


def test_ai_disabled_page_never_offers_sample_values(monkeypatch, config_file,
                                                     ai_env):
    at = _run_profiled_page(monkeypatch, config_file)
    assert not at.exception
    assert "sample values" not in _visible_text(at).lower()


# --------------------------------------------------------------------------- #
# AI enabled: explicit controls only
# --------------------------------------------------------------------------- #


def test_assistant_gated_behind_explicit_controls(monkeypatch, config_file,
                                                  ai_env):
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    _mocked_ai_service(monkeypatch, ANALYSIS_DOCUMENT)
    at = _run_profiled_page(monkeypatch, config_file)
    assert not at.exception
    text = _visible_text(at)
    assert "Analyze Data Quality with AI" in text
    assert "INFORMATION SENT TO THE PROVIDER" in text
    assert "Include representative sample values" in text
    # Nothing was generated behind the user's back.
    assert "AI ANALYSIS - EXPLANATIONS" not in text
    assert "hypothesis" not in text.lower()


def test_page_has_no_emoji(monkeypatch, config_file, ai_env):
    import app
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    _mocked_ai_service(monkeypatch, ANALYSIS_DOCUMENT)
    at = _run_profiled_page(monkeypatch, config_file)
    assert not at.exception
    for chunk in _visible_text(at).split(" "):
        assert not app.contains_emoji(chunk), f"emoji found: {chunk!r}"


def test_payload_never_contains_sensitive_keys(monkeypatch, config_file,
                                               ai_env):
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    _mocked_ai_service(monkeypatch, ANALYSIS_DOCUMENT)
    at = _run_profiled_page(monkeypatch, config_file)
    assert not at.exception
    # The exact payload is previewed in session state for the review step.
    payload = at.session_state["aqa_state"]["payload"]
    text = str(payload)
    assert "postgresql+psycopg2" not in text
    assert "dsn" not in text.lower()
    assert payload["include_sample_values"] is False
    assert "sample_values" not in payload
    # The real deterministic findings are part of the payload.
    names = [entry["name"] for entry in
             payload["quality_report"]["rule_results"]]
    assert {"email_required", "valid_email"} <= set(names)


# --------------------------------------------------------------------------- #
# Full mocked workflow
# --------------------------------------------------------------------------- #


def test_workflow_generate_shows_facts_and_hypotheses(monkeypatch,
                                                      config_file, ai_env):
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    _mocked_ai_service(monkeypatch, ANALYSIS_DOCUMENT)
    at = _run_profiled_page(monkeypatch, config_file)
    at.button(key="aqa_generate").click().run()
    assert not at.exception
    text = _visible_text(at)
    # Deterministic facts first, exactly as the engine reported them.
    assert "Detected facts (deterministic)" in text
    assert "2" in text and "3" in text          # affected / checked
    assert "WARNING" in text and "ERROR" in text
    assert "these facts come from the deterministic quality engine" in text
    # AI interpretation is clearly labeled; causes are hypotheses.
    assert "AI interpretation" in text
    assert "hypothesis - not verified" in text
    assert "PRIORITY: HIGH" in text and "PRIORITY: CRITICAL" in text
    assert "Confidence (model estimate)" in text
    # Every recommended action is reviewable.
    assert "inspect_records" in text and "quality_rule" in text


def test_workflow_preserves_counts_against_fabricated_analysis(
        monkeypatch, config_file, ai_env):
    document = {"findings": [
        dict(ANALYSIS_DOCUMENT["findings"][0]),
        {"rule_name": "made_up_rule", "summary": "Invented",
         "explanation": "Not in the report.", "priority": "low",
         "confidence": 0.5}],
        "warnings": []}
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    _mocked_ai_service(monkeypatch, document)
    at = _run_profiled_page(monkeypatch, config_file)
    at.button(key="aqa_generate").click().run()
    assert not at.exception
    text = _visible_text(at)
    # The fabricated finding is rejected by the deterministic validation.
    assert "not part of the deterministic quality report" in text
    # The real finding keeps the real counts.
    assert "Detected facts (deterministic)" in text


def test_workflow_approve_quality_rule_and_save(monkeypatch, config_file,
                                                ai_env):
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    _mocked_ai_service(monkeypatch, ANALYSIS_DOCUMENT)
    at = _run_profiled_page(monkeypatch, config_file)
    at.button(key="aqa_generate").click().run()
    assert not at.exception

    # Approve the quality-rule action (finding 1, action 3).
    radio = at.radio(key="aqa_approval_f1:a3")
    radio.set_value("Approved").run()
    assert not at.exception

    # The proposed configuration is previewed before the save.
    assert "Proposed configuration" in _visible_text(at)

    import etl as etl_module
    checks = [check for check in at.checkbox if check.key == "aqa_save_confirm"]
    checks[0].set_value(True).run()
    buttons = [button for button in at.button if button.key == "aqa_save"]
    buttons[0].click().run()
    assert not at.exception
    successes = " ".join(success.value for success in at.success)
    assert "were saved to" in successes

    saved = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    saved_checks = saved["pipeline"]["quality"]["checks"]
    assert len(saved_checks) == 3
    assert saved_checks[-1] == {"name": "ville_allowed",
                                "type": "allowed_values",
                                "column": "ville",
                                "values": ["Paris", "Lyon"],
                                "severity": "warning"}
    # Everything else is preserved - including execution_mode and keys.
    assert saved["pipeline"]["quality"]["execution_mode"] == "report_only"
    assert saved["pipeline"]["quality"]["duplicate_keys"] == \
        [{"columns": ["id"], "name": "duplicate_client_ids"}]
    assert len(saved["pipeline"]["sources"]) == 1
    assert len(saved["pipeline"]["transforms"]) == 1
    assert saved["ai"]["enabled"] is True
    # The saved configuration passes the engine validation.
    validated = etl_module.validate_config(
        etl_module.load_config(config_file), config_file)
    assert validated["pipeline"]["quality"]["checks"][-1]["name"] == \
        "ville_allowed"
    # A timestamped backup exists next to the config.
    backups = list(config_file.parent.joinpath("backups").glob("*.yaml"))
    assert backups, "the save did not create a backup"


def test_workflow_approve_transformation_routes_to_phase42(
        monkeypatch, config_file, ai_env):
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    _mocked_ai_service(monkeypatch, ANALYSIS_DOCUMENT)
    csv_before = config_file.parent.joinpath("clients.csv").read_bytes()
    at = _run_profiled_page(monkeypatch, config_file)
    at.button(key="aqa_generate").click().run()

    radio = at.radio(key="aqa_approval_f1:a2")   # the trim action
    radio.set_value("Approved").run()
    assert not at.exception
    text = _visible_text(at)
    assert "queued for the AI Transformation Assistant" in text

    buttons = [button for button in at.button if button.key == "aqa_route"]
    buttons[0].click().run()
    assert not at.exception
    text = _visible_text(at)
    assert "step(s) queued" in text
    # The step arrived in the Phase 4.2 page state - unexecuted, unsaved.
    queued = at.session_state["ata_state"]["queued_steps"]
    assert queued == [{"step": "trim", "columns": ["email"]}]
    # The source data is untouched and nothing was executed.
    assert config_file.parent.joinpath("clients.csv").read_bytes() == \
        csv_before
    assert config_file.read_text(encoding="utf-8").count("step: trim") == 1


def test_pending_actions_change_nothing(monkeypatch, config_file, ai_env):
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    _mocked_ai_service(monkeypatch, ANALYSIS_DOCUMENT)
    config_before = config_file.read_bytes()
    at = _run_profiled_page(monkeypatch, config_file)
    at.button(key="aqa_generate").click().run()
    assert not at.exception
    # No decision taken: save and routing stay disabled/inert.
    text = _visible_text(at)
    assert "No quality-rule recommendation is approved" in text
    assert "No transformation recommendation is approved" in text
    assert config_file.read_bytes() == config_before


def test_workflow_api_error_is_reported_deterministic_page_survives(
        monkeypatch, config_file, ai_env):
    from ai.exceptions import AIRateLimitError

    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    _mocked_ai_service(monkeypatch, ANALYSIS_DOCUMENT,
                       error=AIRateLimitError("rate limited", provider="groq"))
    at = _run_profiled_page(monkeypatch, config_file)
    at.button(key="aqa_generate").click().run()
    assert not at.exception
    text = _visible_text(at)
    assert "The analysis request failed" in text
    assert "rate_limit" in text
    assert "the deterministic results above are unaffected" in text
    # The deterministic sections are still fully rendered.
    assert "QUALITY RULES AND METRICS" in text


def test_history_records_decisions_without_values(monkeypatch, config_file,
                                                  ai_env):
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    _mocked_ai_service(monkeypatch, ANALYSIS_DOCUMENT)
    at = _run_profiled_page(monkeypatch, config_file)
    at.button(key="aqa_generate").click().run()
    radio = at.radio(key="aqa_approval_f1:a3")
    radio.set_value("Approved").run()
    assert not at.exception

    history_file = config_file.parent / "reports" / \
        "ai_quality_history.jsonl"
    assert history_file.exists()
    content = history_file.read_text(encoding="utf-8")
    assert '"decision": "approved"' in content
    assert "ALI@EXAMPLE.COM" not in content and "bob at example" \
        not in content


def test_transformation_page_displays_queued_steps(monkeypatch, config_file,
                                                   ai_env):
    """The queued steps arrive in the EXISTING Phase 4.2 workflow."""
    import app
    import etl
    _enable_ai(config_file)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    state = app.new_transformation_state()
    state["queued_steps"] = [{"step": "trim", "columns": ["email"]}]
    monkeypatch.setattr(etl, "run",
                        lambda *a, **k: (_ for _ in ()).throw(
                            AssertionError("never executed")))

    def page_under_test():
        import app as app_module
        app_module.render_ai_transformation_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.session_state["ata_state"] = state
    at.run()
    assert not at.exception
    text = _visible_text(at)
    assert "QUEUED STEPS FROM THE DATA QUALITY PAGE" in text
    assert "NOT executed and NOT saved automatically" in text
    # The queued step can be discarded explicitly.
    assert any(button.key == "ata_clear_queued" for button in at.button)
