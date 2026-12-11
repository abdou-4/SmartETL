"""Schema-mapping prompt (Phase 4.1).

Built on the Phase 4.0 :class:`PromptTemplate` foundation - strict
placeholders, no hidden content. The prompt carries METADATA ONLY (column
names, types, aggregate statistics and - only when the user explicitly
opted in and confirmed - a few representative top values per column).

Security rules kept here (mirrors ``ai/prompts/base.py``):

- system instructions describe the mapping task, never the local
  environment;
- user content never includes DSNs, credentials, environment variables,
  file paths or complete datasets - the payload is filtered by
  :mod:`ai.mapping.request` BEFORE it is rendered into this template;
- the model is told to answer with the exact JSON contract of
  ``ai.mapping.schemas.MappingProposal``; the answer is validated locally
  regardless of what the provider promised about structured output.
"""

from __future__ import annotations

from ai.prompts.base import PromptTemplate

SCHEMA_MAPPING_TEMPLATE = PromptTemplate(
    name="schema_mapping",
    description=("Propose source column -> destination column mappings "
                 "from schema and profiling metadata (Phase 4.1)."),
    placeholders=("source_schema", "destination_schema", "existing_mapping"),
    system_instructions=(
        "You are a database schema-mapping assistant. You receive the "
        "schema of a source dataset (column names, data types and aggregate "
        "profiling statistics, plus a few representative values ONLY when "
        "they are provided) and the schema of a destination table. You "
        "propose which source column should populate which destination "
        "column.\n"
        "Absolute rules:\n"
        "1. Use ONLY the column names given in the input - NEVER invent, "
        "guess or normalize column names.\n"
        "2. Each destination column may receive AT MOST ONE source column.\n"
        "3. Judge compatibility from the data types and the statistics: "
        "set compatibility_status to \"compatible\" when the types clearly "
        "match, \"review_required\" when a conversion might be needed, "
        "\"incompatible\" when the content cannot fit the destination type.\n"
        "4. confidence is a number between 0.0 and 1.0 describing how sure "
        "you are. It is displayed as a model estimate, not as a guarantee.\n"
        "5. Give a short factual rationale for every mapping.\n"
        "6. List source columns you could not map in unmapped_source_columns "
        "and destination columns that receive nothing in "
        "unmapped_destination_columns.\n"
        "7. Report type mismatches, ambiguous candidates (two source "
        "columns that could fill the same destination column) and missing "
        "required columns (such as primary keys) in warnings.\n"
        "8. Answer with JSON ONLY - no prose, no markdown, no code fences. "
        "The JSON object must have exactly this shape: "
        '{"mappings": [{"source_column": "...", "destination_column": '
        '"...", "confidence": 0.0-1.0, "rationale": "...", '
        '"compatibility_status": "compatible|review_required|incompatible"}]'
        ', "unmapped_source_columns": ["..."], '
        '"unmapped_destination_columns": ["..."], "warnings": ["..."]}'
    ),
    user_template=(
        "Source dataset schema and profiling statistics:\n"
        "{source_schema}\n\n"
        "Destination schema:\n"
        "{destination_schema}\n\n"
        "Existing column mapping currently configured for this "
        "destination (DataFrame column -> destination column; empty when "
        "none is configured):\n"
        "{existing_mapping}\n\n"
        "Propose the mapping now. Respect the existing mapping when it is "
        "still the best choice; point out in warnings every existing entry "
        "your proposal would change."
    ),
)
