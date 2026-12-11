"""Dynamic discovery of the REAL transformation registry (Phase 4.2).

The AI must know which transformations SmartETL actually supports - the
single source of truth is the engine's own registry (``etl.TRANSFORMS``,
populated by :func:`etl.register_transform`). Nothing is hardcoded here:

- :func:`transformation_catalog` reads the registry at call time and
  returns every registered transformation with its allowed options and
  its own docstring (the description the prompt and the interface show);
- :func:`has_transformation` is the existence check the deterministic
  validator uses - a transformation name the AI invents is rejected;
- :func:`validate_step` / :func:`validate_steps` reuse the engine's
  parameter validators (the same ``register_transform`` validators that
  ``etl.py validate-config`` runs), so a recommendation that would not
  pass configuration validation is rejected BEFORE it can be previewed
  or saved.

``etl`` is imported lazily (inside the functions): the AI layer must stay
importable without the engine, exactly like ``AIService.from_yaml``
avoids importing ``etl``. ``etl`` never imports ``ai``, so there is no
cycle either way - the lazy import only keeps the AI layer lightweight.

No executable code is produced or stored here: the registry is read as
DATA (names, option names, docstrings).
"""

from __future__ import annotations

import inspect
from typing import Any


def transformation_catalog() -> list[dict[str, Any]]:
    """Every registered transformation, as DATA (never a hardcoded list).

    Each entry: ``name`` (the registry key / ``step`` value), ``options``
    (the allowed option keys besides ``step``) and ``description`` (the
    first line of the transformation's own docstring). The order is the
    registry's sorted name order, so the catalog is stable between
    prompt renders.
    """
    import etl  # lazy: see module docstring

    catalog: list[dict[str, Any]] = []
    for name in sorted(etl.TRANSFORMS):
        _function, allowed, _validator = etl.TRANSFORMS[name]
        doc = inspect.getdoc(func_of(name)) or ""
        first_line = doc.splitlines()[0].strip() if doc else ""
        catalog.append({
            "name": name,
            "options": sorted(allowed),
            "description": first_line,
        })
    return catalog


def func_of(name: str) -> Any:
    """The registered transformation function (``None`` when unknown).

    Exposed for the dry-run preview, which applies the ENGINE's own
    deterministic functions - never AI-generated code.
    """
    import etl  # lazy: see module docstring

    entry = etl.TRANSFORMS.get(str(name))
    return entry[0] if entry else None


def has_transformation(name: Any) -> bool:
    """True when ``name`` is registered in the REAL registry."""
    import etl  # lazy: see module docstring

    return str(name) in etl.TRANSFORMS


def allowed_options(name: str) -> set[str]:
    """The allowed option keys of one registered transformation (empty set
    for unknown names)."""
    import etl  # lazy: see module docstring

    entry = etl.TRANSFORMS.get(str(name))
    return set(entry[1]) if entry else set()


def validate_step(step: Any) -> list[str]:
    """Validate ONE transform step with the engine's own rules.

    Returns a list of error messages (empty = valid). The checks are
    exactly the configuration-time checks of the engine: known
    transformation name, no unknown options, parameter types and
    presence - via the ``register_transform`` validators.
    """
    import etl  # lazy: see module docstring

    if not isinstance(step, dict):
        return ["A transform step must be a mapping "
                f"(with a 'step' name), got {step!r}."]
    name = step.get("step")
    if not name:
        return ["A transform step needs a 'step' name."]
    if not has_transformation(name):
        available = ", ".join(sorted(etl.TRANSFORMS))
        return [f"Unknown transformation '{name}'. Available "
                f"transformations: {available}."]
    errors: list[str] = []
    _function, allowed, validator = etl.TRANSFORMS[name]
    unknown = sorted(set(step) - {"step"} - allowed)
    if unknown:
        errors.append(
            f"Transformation '{name}' has unsupported option(s): "
            f"{', '.join(unknown)}. Allowed: "
            f"{', '.join(sorted(allowed)) or 'none'}.")
    parameters = {key: value for key, value in step.items() if key != "step"}
    for message in validator(parameters):
        errors.append(f"Transformation '{name}': {message}")
    return errors


def validate_steps(steps: list[Any]) -> list[str]:
    """Validate a LIST of steps (indices included in the messages)."""
    errors: list[str] = []
    if not isinstance(steps, list):
        return ["The transformation list must be a list of steps."]
    for index, step in enumerate(steps, start=1):
        for message in validate_step(step):
            errors.append(f"Transform step {index}: {message}")
    return errors


# ---- column-state simulation (deterministic ordering checks) -------------- #


def step_referenced_columns(step: dict) -> list[str]:
    """The column names a step READS (must exist before the step runs).

    ``rename`` reads its mapping KEYS; ``select_columns`` / ``trim`` /
    ``lower`` read ``columns``; ``deduplicate`` reads ``subset``;
    ``filter`` reads ``column``; ``add_column`` reads nothing (its
    ``name`` is CREATED by the step).
    """
    name = str(step.get("step", ""))
    if name == "rename":
        mapping = step.get("mapping")
        if isinstance(mapping, dict):
            return [str(key) for key in mapping]
        return []
    if name in ("select_columns", "trim", "lower"):
        columns = step.get("columns")
        if isinstance(columns, list):
            return [str(column) for column in columns]
        return []
    if name == "deduplicate":
        subset = step.get("subset")
        if isinstance(subset, list):
            return [str(column) for column in subset]
        return []
    if name == "filter":
        column = step.get("column")
        return [str(column)] if column else []
    return []


def columns_after_steps(steps: list[dict],
                        initial_columns: list[str]) -> list[str]:
    """The column list after applying ``steps``, simulated from the
    initial columns of the dataset.

    Only the transformations that CHANGE the column set are simulated
    (``select_columns`` keeps, ``rename`` renames, ``add_column`` adds);
    every other registered transformation leaves the columns untouched.
    Unknown steps are ignored here - name existence is checked separately
    by :func:`validate_step`.
    """
    columns = [str(column) for column in initial_columns]
    for step in steps:
        if not isinstance(step, dict):
            continue
        name = str(step.get("step", ""))
        if name == "select_columns":
            wanted = step.get("columns")
            if isinstance(wanted, list):
                wanted_names = [str(column) for column in wanted]
                columns = [column for column in columns
                           if column in wanted_names]
        elif name == "rename":
            mapping = step.get("mapping")
            if isinstance(mapping, dict):
                columns = [str(mapping.get(column, column))
                           for column in columns]
        elif name == "add_column":
            new_name = step.get("name")
            if isinstance(new_name, str) and new_name \
                    and new_name not in columns:
                columns.append(new_name)
    return columns


__all__ = ["transformation_catalog", "func_of", "has_transformation",
           "allowed_options", "validate_step", "validate_steps",
           "step_referenced_columns", "columns_after_steps"]
