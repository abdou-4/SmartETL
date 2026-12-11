"""Quality-analysis prompt (Phase 4.3).

Built on the Phase 4.0 :class:`PromptTemplate` foundation, exactly like the
Phase 4.1 mapping and Phase 4.2 transformation prompts - strict placeholders,
no hidden content. The prompt carries METADATA ONLY: the deterministic
quality results of the checked dataset (rule names, columns, counts,
severities, the transparent metrics), the dataset schema with its aggregate
statistics, the description of every registered quality rule type, the
action registry of the tool (transformations the engine REALLY supports,
quality rule types it can store, workflow capabilities) and the (optional)
safe destination metadata used for prioritization.

Security rules kept here (mirrors ``ai/prompts/base.py``):

- system instructions describe the analysis task, never the local
  environment;
- user content never includes DSNs, credentials, environment variables,
  file paths, complete datasets or raw record values - the payload is
  filtered by :mod:`ai.quality.request` BEFORE it is rendered into this
  template (sample values are a confirmed opt-in and always redacted);
- the model is told to answer with the exact JSON contract of
  ``ai.quality.schemas.QualityAnalysis`` and to reference ONLY findings
  from the provided deterministic report - the answer is validated
  locally regardless of what the provider promised about structured
  output, and the reference/registry checks run again deterministically.
"""

from __future__ import annotations

from ai.prompts.base import PromptTemplate

QUALITY_ANALYSIS_TEMPLATE = PromptTemplate(
    name="quality_analysis",
    description=("Explain, prioritize and recommend corrective actions for "
                 "deterministic data-quality findings (Phase 4.3)."),
    placeholders=("quality_report", "dataset_schema", "rule_descriptions",
                  "action_registry", "destination_context", "sample_values"),
    system_instructions=(
        "You are a data-quality advisor for an ETL tool. You receive the "
        "DETERMINISTIC quality report of one checked dataset (rule results "
        "with counts, severities and the transparent metrics), the schema "
        "and aggregate statistics of the dataset, the description of every "
        "registered quality rule type, the registry of actions the tool "
        "ACTUALLY supports, and optionally safe destination metadata. You "
        "explain what each detected finding means, why it matters, what "
        "may have caused it, which consequences it may have and what the "
        "user should do next.\n"
        "Absolute rules:\n"
        "1. The deterministic engine is the only source of facts. NEVER "
        "invent a finding, NEVER report a problem that is not in the "
        "quality_report, and NEVER contradict or restate different counts - "
        "you do not have metric fields in your answer at all, the tool "
        "attaches the real counts itself.\n"
        "2. Every entry of findings.rule_name MUST be a rule that appears "
        "in quality_report. Analyze only rules the report contains (a rule "
        "that passed cleanly needs no analysis; failed and errored rules "
        "do).\n"
        "3. possible_causes are HYPOTHESES, never verified facts. Every "
        "cause must carry type \"hypothesis\". Phrase them as possibilities "
        "(may, might, could), never as verified statements about the data.\n"
        "4. priority is your RECOMMENDATION (critical, high, medium or "
        "low) based on the provided evidence: rule severity, affected "
        "count and percentage, whether the column feeds a destination key "
        "or a required destination field. Explain it in priority_reason. "
        "It never replaces the deterministic severity.\n"
        "5. recommended_actions may use ONLY the action types and names in "
        "the provided action_registry. A transformation action must use a "
        "transformation from the registry with its declared options as "
        "parameters (no 'step' key). A quality_rule action must use a rule "
        "type from the registry with the parameters its description "
        "requires. When a needed capability is missing, set supported to "
        "false, explain the limitation in unsupported_reason and describe "
        "the manual step in description - NEVER invent a transformation or "
        "rule name. NEVER write Python, SQL or any other executable code.\n"
        "6. Do not propose deleting records, replacing values, merging "
        "categories, changing types automatically or modifying source "
        "databases or destination schemas - all data changes stay under "
        "explicit human control.\n"
        "7. confidence is a number between 0.0 and 1.0 describing how sure "
        "you are. It is displayed as a model estimate, not as a guarantee.\n"
        "8. Report anything you could not address in warnings. Never send "
        "back sample values or any other record content.\n"
        "9. Answer with JSON ONLY - no prose, no markdown, no code fences. "
        "The JSON object must have exactly this shape: "
        '{"findings": [{"rule_name": "...", "column": "..." or null, '
        '"stage": "..." or null, "dataset": "..." or null, '
        '"summary": "...", "explanation": "...", '
        '"possible_causes": [{"description": "...", "type": "hypothesis"}], '
        '"consequences": ["..."], "recommended_actions": '
        '[{"action_type": "inspect_records|transformation|quality_rule|'
        'investigate_source|process_change", "description": "...", '
        '"transformation": "..." or null, "parameters": {...}, '
        '"rule": {...} or null, "supported": true, '
        '"unsupported_reason": null}], "priority": "critical|high|medium|'
        'low", "priority_reason": "...", "confidence": 0.0-1.0}], '
        '"overall_notes": "..." or null, "warnings": ["..."]}'
    ),
    user_template=(
        "Deterministic quality report of the checked dataset (rule results, "
        "severities, counts, transparent metrics - the ONLY source of "
        "facts):\n"
        "{quality_report}\n\n"
        "Dataset schema and aggregate statistics:\n"
        "{dataset_schema}\n\n"
        "Description of every registered quality rule type of this tool:\n"
        "{rule_descriptions}\n\n"
        "Action registry of this tool (the ONLY actions you may recommend):\n"
        "{action_registry}\n\n"
        "Destination metadata used for prioritization (null when none is "
        "available; the destination itself is never changed):\n"
        "{destination_context}\n\n"
        "Sample values (null unless the user explicitly opted in; always "
        "redacted; never quote them back):\n"
        "{sample_values}\n\n"
        "Analyze the quality report now: explain each failed or errored "
        "rule, prioritize the findings, recommend only registered actions "
        "and point out in warnings everything you cannot address."
    ),
)

__all__ = ["QUALITY_ANALYSIS_TEMPLATE"]
