"""AI Schema Mapping Assistant (Phase 4.1).

The one package behind the "AI Schema Mapping" page. It uses the EXISTING
Phase 4.0 AI infrastructure (``ai.service.AIService`` + the three provider
adapters) - it never instantiates a provider SDK client, never reads
``.env`` and never touches config.yaml itself.

Layers:

- :mod:`ai.mapping.schemas`      - pydantic response models (structured
  output contract; validated locally on EVERY answer);
- :mod:`ai.mapping.source`       - source schema + profiling summary built
  from the existing profiling engine report (no second profiling
  implementation);
- :mod:`ai.mapping.destination`  - destination schema extraction through the
  EXISTING destination connectors (``inspect_destination``) - PostgreSQL,
  SQLite, DuckDB and Parquet; columns are never invented;
- :mod:`ai.mapping.request`      - the mapping request payload (metadata
  only by default, opt-in representative sample values, basic sensitive
  redaction, DSN/key/env filtering);
- :mod:`ai.mapping.validation`   - deterministic post-AI validation (source
  and destination column existence, duplicates, conflicts, type
  compatibility, primary-key coverage) - AI never overrides it;
- :mod:`ai.mapping.service`      - the assistant facade used by the
  interface: builds the request through the shared prompt module, calls
  ``AIService.generate_structured`` and validates the answer.

Privacy rules (kept in one place here):

- the payload NEVER contains passwords, DSNs, API keys, environment
  variables or complete datasets;
- sample values are opt-in, limited in count, pass a basic redaction pass
  and require an explicit confirmation in the interface before sending;
- model-generated JSON is returned as data - nothing is ever executed.
"""

from __future__ import annotations

from ai.mapping.schemas import MappingProposal, ProposedMapping
from ai.mapping.service import MappingResult, SchemaMappingService

__all__ = ["MappingProposal", "ProposedMapping", "MappingResult",
           "SchemaMappingService"]
