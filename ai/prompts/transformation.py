"""Transformation-recommendation prompt (Phase 4.2).

Built on the Phase 4.0 :class:`PromptTemplate` foundation, exactly like
the Phase 4.1 mapping prompt - strict placeholders, no hidden content.
The prompt carries METADATA ONLY: dataset schema and aggregate
statistics, the deterministic quality findings, the REAL transformation
registry (read from the engine at request time), the existing
transformation configuration and the (optional) destination context.

Security rules kept here (mirrors ``ai/prompts/base.py``):

- system instructions describe the recommendation task, never the local
  environment;
- user content never includes DSNs, credentials, environment variables,
  file paths or complete datasets - the payload is filtered by
  :mod:`ai.transformation.request` BEFORE it is rendered into this
  template;
- the model is told to answer with the exact JSON contract of
  ``ai.transformation.schemas.TransformationProposal`` and to use ONLY
  transformation names from the provided registry - the answer is
  validated locally regardless of what the provider promised about
  structured output, and the registry check runs again deterministically.
"""

from __future__ import annotations

from ai.prompts.base import PromptTemplate

TRANSFORMATION_RECOMMENDATION_TEMPLATE = PromptTemplate(
    name="transformation_recommendation",
    description=("Recommend registered transformations from profiling "
                 "statistics and quality findings (Phase 4.2)."),
    placeholders=("dataset_profile", "quality_findings",
                  "transformation_registry", "existing_transforms",
                  "destination_context"),
    system_instructions=(
        "You are a data-transformation advisor for an ETL tool. You "
        "receive the schema and aggregate profiling statistics of a "
        "dataset, deterministic quality findings, the list of "
        "transformations the tool ACTUALLY supports, the transformations "
        "already configured, and optionally the schema of a destination "
        "with its approved column mapping. You recommend transformations "
        "that improve consistency and compatibility.\n"
        "Absolute rules:\n"
        "1. Recommend ONLY transformations from the provided registry - "
        "NEVER invent, rename or approximate a transformation name, and "
        "NEVER write Python, SQL or any other executable code. When a "
        "needed capability is missing from the registry, say so in "
        "warnings instead of proposing something that does not exist.\n"
        "2. Every recommendation must be justified by the actual data: "
        "base it on the provided statistics and findings, and explain "
        "the detected issue, the expected benefit and realistic risks.\n"
        "3. parameters must use ONLY the option keys the registry "
        "declares for that transformation, with correct types. Do not "
        "include a 'step' key - it is added automatically.\n"
        "4. Do not repeat a transformation that the existing_transforms "
        "list already applies with the same parameters; if the existing "
        "configuration covers a finding, mention that in warnings "
        "instead.\n"
        "5. Order matters: later steps see the column names produced by "
        "earlier steps (rename/select_columns/add_column change the "
        "column set). Recommend steps in a runnable order.\n"
        "6. confidence is a number between 0.0 and 1.0 describing how "
        "sure you are. It is displayed as a model estimate, not as a "
        "guarantee.\n"
        "7. When a destination schema is provided, also check "
        "compatibility: source columns the approved mapping does not "
        "cover, destination columns nothing populates, and values that "
        "may exceed destination length limits. Never propose changing "
        "the destination itself.\n"
        "8. Report anything you could not address in warnings.\n"
        "9. Answer with JSON ONLY - no prose, no markdown, no code "
        "fences. The JSON object must have exactly this shape: "
        '{"recommendations": [{"column": "..." or null, '
        '"transformation": "...", "parameters": {...}, "reason": "...", '
        '"expected_benefit": "...", "risks": ["..."], '
        '"confidence": 0.0-1.0}], "warnings": ["..."]}'
    ),
    user_template=(
        "Dataset schema and profiling statistics:\n"
        "{dataset_profile}\n\n"
        "Deterministic quality findings (categories, affected columns, "
        "counts):\n"
        "{quality_findings}\n\n"
        "Transformation registry of this tool (the ONLY transformations "
        "you may recommend, with their allowed options):\n"
        "{transformation_registry}\n\n"
        "Transformations already configured for this pipeline, in "
        "order:\n"
        "{existing_transforms}\n\n"
        "Destination context (null when no destination was selected):\n"
        "{destination_context}\n\n"
        "Recommend transformations now. Respect the existing "
        "transformations; point out in warnings every existing step your "
        "recommendations would make redundant or conflict with."
    ),
)

__all__ = ["TRANSFORMATION_RECOMMENDATION_TEMPLATE"]
