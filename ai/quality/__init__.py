"""AI Data Quality Assistant (Phase 4.3).

Explains, prioritizes and recommends corrective actions for the findings
of the DETERMINISTIC quality engine (``profiling.quality``) - it never
replaces the engine, never re-computes any metric and never changes any
data. Public surface:

- :class:`ai.quality.schemas.QualityAnalysis` - the structured-output
  contract (validated on every response);
- :mod:`ai.quality.request` - privacy-safe payload building from the real
  quality report;
- :mod:`ai.quality.validation` - deterministic post-validation (finding
  references, registry membership, fabricated-count rejection);
- :class:`ai.quality.service.QualityAssistantService` - the facade the
  interface talks to (on top of the Phase 4.0 AIService);
- :mod:`ai.quality.history` - the small decision history (identifiers
  only, never record values).
"""

from ai.quality.schemas import (ACTION_TYPES, PRIORITIES, PossibleCause,
                                QualityAnalysis, QualityFindingAnalysis,
                                RecommendedAction)
from ai.quality.service import (QualityAssistantService, QualityResult,
                                QualityValidation, validate_analysis)

__all__ = ["ACTION_TYPES", "PRIORITIES", "PossibleCause", "QualityAnalysis",
           "QualityFindingAnalysis", "RecommendedAction",
           "QualityAssistantService", "QualityResult", "QualityValidation",
           "validate_analysis"]
