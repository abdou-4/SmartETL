"""Structured transformation metadata (Phase 3: extensibility architecture).

The transformation registry (``transformations.registry``) already answers
"WHICH transformations exist and WHICH options do they accept". This module
adds the DESCRIPTION layer the future generic interface needs to render
configuration forms automatically:

- :class:`TransformParam`     - one parameter (name, label, data type,
                                required/optional, default, available
                                options, validation help);
- :class:`TransformMetadata`  - one transformation (identity, category,
                                parameter descriptors, deterministic flag,
                                data-modification flags, input
                                requirements).

Every piece of metadata describes what the implementation ACTUALLY does -
the descriptors for the built-in transformations are written next to their
functions in ``registry.py``, and transforms registered WITHOUT explicit
metadata are still discoverable through a synthesized entry derived from
the registry itself (docstring + allowed options), so no registered
transformation can be invisible to the discovery APIs.

Pure data: no pandas execution, no Streamlit, no AI imports.
"""

from __future__ import annotations

import inspect
from dataclasses import dataclass
from typing import Any, Callable

# The parameter data types the interface can render. "value" is the
# free-form scalar (a constant compared against or written into a column),
# which YAML may spell as string, number or boolean.
PARAM_TYPES: frozenset[str] = frozenset({
    "string", "string_list", "mapping", "value", "bool", "int", "float",
})

# The transformation categories (stable identifiers used by the interface
# to group the transformation picker). "unknown" is the NEUTRAL category of
# a synthesized entry (C5): the registry does not guess what a
# metadata-less transformation does, it says so.
CATEGORIES: frozenset[str] = frozenset({
    "columns",     # selects, renames or adds columns
    "rows",        # filters or removes rows
    "text",        # cleans text values inside columns
    "unknown",     # synthesized entry - no hand-written category yet
})


@dataclass(frozen=True)
class TransformParam:
    """One parameter of a registered transformation.

    ``type`` is one of :data:`PARAM_TYPES`; ``options`` lists the allowed
    values for enumeration-like parameters; ``constraint`` is the
    human-readable validation rule the registry's validator enforces (shown
    as field help by the future interface).
    """

    name: str
    label: str
    type: str
    required: bool = False
    default: Any = None
    options: tuple[str, ...] = ()
    constraint: str = ""
    description: str = ""

    def as_dict(self) -> dict[str, Any]:
        """JSON-serializable dictionary form."""
        return {
            "name": self.name,
            "label": self.label,
            "type": self.type,
            "required": self.required,
            "default": self.default,
            "options": list(self.options),
            "constraint": self.constraint,
            "description": self.description,
        }


@dataclass(frozen=True)
class TransformMetadata:
    """Full structured description of ONE registered transformation.

    ``deterministic`` / ``modifies_data`` / ``creates_columns`` describe
    the operation the function performs (again: what the implementation
    really does); ``input_requirements`` is the human-readable requirement
    the function places on the incoming DataFrame (e.g. the named columns
    must exist).

    The three behaviour flags are ``bool | None``: ``None`` means UNKNOWN
    and is used ONLY by synthesized entries (C5) - the registry never
    invents behaviour it has not been told about. ``batch_safe`` states
    whether the transformation may run on a batch INDEPENDENTLY of the
    other batches; it is DERIVED by the registry from the authoritative
    ``BATCH_SAFE_TRANSFORMS`` set (C4) - a hand-written descriptor cannot
    override it.
    """

    name: str
    display_name: str
    description: str
    category: str
    parameters: tuple[TransformParam, ...] = ()
    deterministic: bool | None = True
    modifies_data: bool | None = False   # changes values or removes rows
    creates_columns: bool | None = False  # adds a derived column
    input_requirements: str = ""
    output_type: str = "DataFrame"
    synthesized: bool = False             # True when generated, not hand-written
    # Appended LAST (C4) so positional callers written before the field
    # existed keep binding their arguments to the same fields.
    batch_safe: bool = False              # derived from BATCH_SAFE_TRANSFORMS

    def as_dict(self) -> dict[str, Any]:
        """JSON-serializable dictionary form."""
        return {
            "name": self.name,
            "display_name": self.display_name,
            "description": self.description,
            "category": self.category,
            "parameters": [entry.as_dict() for entry in self.parameters],
            "required_parameters": [entry.name for entry in self.parameters
                                    if entry.required],
            "optional_parameters": [entry.name for entry in self.parameters
                                    if not entry.required],
            "deterministic": self.deterministic,
            "modifies_data": self.modifies_data,
            "creates_columns": self.creates_columns,
            "input_requirements": self.input_requirements,
            "output_type": self.output_type,
            "batch_safe": self.batch_safe,
        }

    def required_parameters(self) -> tuple[TransformParam, ...]:
        """The parameters a step MUST configure."""
        return tuple(entry for entry in self.parameters if entry.required)

    def optional_parameters(self) -> tuple[TransformParam, ...]:
        """The parameters a step MAY omit."""
        return tuple(entry for entry in self.parameters
                     if not entry.required)


def synthesize_metadata(name: str,
                        function: Callable[..., Any],
                        allowed_options: set[str]) -> TransformMetadata:
    """A minimal metadata entry for a transform registered WITHOUT one.

    Derived ONLY from what the registry already knows (the function's
    docstring and its allowed option names), so every registered
    transformation is discoverable even when its author did not write
    descriptors yet. Options cannot be classified as required/optional
    automatically, so they are all listed as optional free-form values -
    the engine's own validators stay the authoritative checks.

    C5 - no unsupported assumptions: the category is the neutral
    ``"unknown"`` and the behaviour flags (deterministic / modifies_data /
    creates_columns) are ``None`` (= unknown), because a docstring cannot
    prove what the function does to the data. The engine's execution
    semantics and validators stay the authoritative checks.
    """
    doc = inspect.getdoc(function) or ""
    first_line = doc.splitlines()[0].strip() if doc else ""
    parameters = tuple(
        TransformParam(name=option, label=option, type="value",
                       required=False,
                       description="Allowed option (no descriptor written "
                                   "yet - see the registry validator).")
        for option in sorted(allowed_options)
    )
    return TransformMetadata(
        name=name,
        display_name=name,
        description=first_line,
        category="unknown",
        parameters=parameters,
        deterministic=None,
        modifies_data=None,
        creates_columns=None,
        input_requirements="",
        output_type="DataFrame",
        synthesized=True,
    )


__all__ = [
    "PARAM_TYPES",
    "CATEGORIES",
    "TransformParam",
    "TransformMetadata",
    "synthesize_metadata",
]
