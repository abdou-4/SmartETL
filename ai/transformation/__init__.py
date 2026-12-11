"""AI Transformation Recommendation Assistant (Phase 4.2).

Package layout (mirrors ``ai.mapping``, the Phase 4.1 assistant):

- ``registry``    - the REAL transformation registry, read dynamically
  from the engine (the AI may only recommend what is registered);
- ``schemas``     - the pydantic structured-output contract;
- ``request``     - the payload builder with the privacy rules
  (metadata only, opt-in redacted samples, sensitive-key stripping);
- ``validation``  - deterministic validation (the AI never wins against
  it): registry names, engine parameter validators, column existence at
  the step's position, ordering, duplicates, destination compatibility;
- ``service``     - the facade on top of the shared Phase 4.0 AIService;
- ``preview``     - the dry-run preview (safe copy, engine functions
  only, full-dataset profiling, no writes of any kind).

The assistant only PROPOSES: every recommendation must be reviewed,
optionally previewed with a dry run and explicitly approved before it
can be saved through the existing configuration service. Nothing is
executed automatically.
"""

from ai.transformation.schemas import (ProposedTransformation,  # noqa: F401
                                       TransformationProposal)
from ai.transformation.service import (TransformationAssistantService,  # noqa: E501,F401
                                       TransformationResult)
from ai.transformation.validation import (TransformationIssue,  # noqa: F401
                                          TransformationValidation,
                                          ValidatedTransformation,  # noqa: F401
                                          approved_steps,  # noqa: F401
                                          build_step,  # noqa: F401
                                          merged_steps,  # noqa: F401
                                          validate_proposal)  # noqa: F401

__all__ = ["ProposedTransformation", "TransformationProposal",
           "TransformationAssistantService", "TransformationResult",
           "TransformationIssue", "TransformationValidation",
           "ValidatedTransformation", "build_step", "validate_proposal",
           "approved_steps", "merged_steps"]
