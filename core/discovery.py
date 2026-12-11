"""Unified component discovery - ONE question-answering layer for the
application services and the future interface.

The registries already know everything; this module makes asking
CONVENIENT and CONSISTENT. Application services (and in Phase 4 the new
generic pipeline-building interface) call:

- :func:`available_sources`          - which source connectors exist?
- :func:`available_destinations`     - which destination connectors exist?
- :func:`available_transformations`  - which transformations exist?
- :func:`describe_component`         - what IS this component (metadata)?
- :func:`component_config_schema`    - how is it configured (fields)?
- :func:`validate_component_config`  - would this configuration be valid?
- :func:`component_catalog`          - everything at once (one payload).

Every answer is STRUCTURED, JSON-serializable metadata built from the
registries - callers never import connector or transformation modules and
never hardcode component lists.

Layering rules (Phase 2 kept, Phase 3 extended):

- this module imports the REGISTRIES (``connectors``,
  ``transformations``) - never the interface, never ``etl``, never ``ai``;
- no Streamlit anywhere here; the interface consumes this layer, not the
  other way round;
- component lists live in the registries, not in ``app.py`` or page
  modules.

Adding a connector or a transformation needs NO change here: it appears in
the discovery payloads as soon as it is registered.
"""

from __future__ import annotations

from typing import Any

from connectors import (DESTINATION_CONNECTORS, SOURCE_CONNECTORS,
                        get_destination_connector, get_source_connector)
from connectors.base import TransformError
from transformations.registry import (TRANSFORMS, get_transform_metadata)

#: The component kinds the discovery APIs accept.
COMPONENT_KINDS: tuple[str, ...] = ("source", "destination", "transformation")


class UnknownComponentError(LookupError):
    """Unknown component kind or identifier in a discovery lookup.

    Subclasses ``LookupError`` so callers can treat it like a KeyError
    while the message stays human-readable.
    """


def _unknown(kind: str, identifier: str) -> UnknownComponentError:
    if kind not in COMPONENT_KINDS:
        return UnknownComponentError(
            f"Unknown component kind {kind!r} - use one of: "
            f"{', '.join(COMPONENT_KINDS)}.")
    if kind == "source":
        return UnknownComponentError(
            f"Unknown source connector {identifier!r}. Registered sources: "
            f"{', '.join(sorted(SOURCE_CONNECTORS))}.")
    if kind == "destination":
        return UnknownComponentError(
            f"Unknown destination connector {identifier!r}. Registered "
            f"destinations: {', '.join(sorted(DESTINATION_CONNECTORS))}.")
    return UnknownComponentError(
        f"Unknown transformation {identifier!r}. Registered "
        f"transformations: {', '.join(sorted(TRANSFORMS))}.")


# --------------------------------------------------------------------------- #
# Discovery payloads
# --------------------------------------------------------------------------- #


def available_sources() -> list[dict[str, Any]]:
    """Every registered source connector as structured metadata."""
    from connectors import list_source_metadata
    return [entry.as_dict() for entry in list_source_metadata()]


def available_destinations() -> list[dict[str, Any]]:
    """Every registered destination connector as structured metadata."""
    from connectors import list_destination_metadata
    return [entry.as_dict() for entry in list_destination_metadata()]


def available_transformations() -> list[dict[str, Any]]:
    """Every registered transformation as structured metadata."""
    from transformations import list_transform_metadata
    return [entry.as_dict() for entry in list_transform_metadata()]


def describe_component(kind: str, identifier: str) -> dict[str, Any]:
    """The full metadata of ONE component.

    ``kind`` is ``"source"``, ``"destination"`` or ``"transformation"``;
    ``identifier`` is the stable registry identifier (the connector
    ``type_name`` / the transformation ``step`` name). Raises
    :class:`UnknownComponentError` for an unknown kind or identifier.
    """
    kind = str(kind)
    identifier = str(identifier)
    if kind == "source":
        if identifier not in SOURCE_CONNECTORS:
            raise _unknown(kind, identifier)
        from connectors import get_source_metadata
        return get_source_metadata(identifier).as_dict()
    if kind == "destination":
        if identifier not in DESTINATION_CONNECTORS:
            raise _unknown(kind, identifier)
        from connectors import get_destination_metadata
        return get_destination_metadata(identifier).as_dict()
    if kind == "transformation":
        from transformations import get_transform_metadata
        try:
            return get_transform_metadata(identifier).as_dict()
        except TransformError as exc:
            raise _unknown(kind, identifier) from exc
    raise _unknown(kind, identifier)


def component_config_schema(kind: str, identifier: str) -> list[dict[str, Any]]:
    """The configuration fields of ONE component (form descriptors).

    Connectors answer with their :class:`~connectors.metadata.ConfigField`
    descriptors; transformations answer with their parameter descriptors.
    Raises :class:`UnknownComponentError` for an unknown kind/identifier.
    """
    kind = str(kind)
    identifier = str(identifier)
    if kind == "source":
        if identifier not in SOURCE_CONNECTORS:
            raise _unknown(kind, identifier)
        from connectors import get_source_config_schema
        return [entry.as_dict()
                for entry in get_source_config_schema(identifier)]
    if kind == "destination":
        if identifier not in DESTINATION_CONNECTORS:
            raise _unknown(kind, identifier)
        from connectors import get_destination_config_schema
        return [entry.as_dict()
                for entry in get_destination_config_schema(identifier)]
    if kind == "transformation":
        try:
            return [entry.as_dict()
                    for entry in get_transform_metadata(identifier).parameters]
        except TransformError as exc:
            raise _unknown(kind, identifier) from exc
    raise _unknown(kind, identifier)


def validate_component_config(kind: str, identifier: str,
                              config: dict[str, Any] | None) -> list[str]:
    """Validate ONE component's configuration, returning error messages.

    Uses exactly the SAME checks the engine runs at configuration time:

    - sources/destinations: the connector's own ``validate_config`` plus
      the required-option and unknown-option checks of the engine;
    - transformations: the registry's unknown-option and parameter
      validators (an empty ``config`` is valid for a transformation that
      only has optional parameters, NOT for one with required ones).

    An empty list means the configuration is acceptable. Raises
    :class:`UnknownComponentError` for an unknown kind/identifier.
    """
    kind = str(kind)
    identifier = str(identifier)
    config = dict(config or {})
    if not isinstance(config, dict):     # defensive: callers pass mappings
        return ["The configuration must be a mapping."]

    if kind in ("source", "destination"):
        if kind == "source":
            if identifier not in SOURCE_CONNECTORS:
                raise _unknown(kind, identifier)
            connector = get_source_connector(identifier)
        else:
            if identifier not in DESTINATION_CONNECTORS:
                raise _unknown(kind, identifier)
            connector = get_destination_connector(identifier)
        errors: list[str] = []
        # The same option checks the engine applies before a run: every
        # required option present, every option declared by the connector.
        # 'type' and 'name' are the structural keys the engine always
        # accepts on a source/destination definition.
        declared = (set(connector.required_options)
                    | set(connector.optional_options)
                    | {"type", "name"})
        for name in sorted(connector.required_options):
            if not config.get(name):
                errors.append(f"'{name}' is required.")
        for name in sorted(set(config) - set(declared)):
            errors.append(f"unknown option '{name}'.")
        errors.extend(connector.validate_config(config))
        return errors

    if kind == "transformation":
        if identifier not in TRANSFORMS:
            raise _unknown(kind, identifier)
        _function, allowed, validator = TRANSFORMS[identifier]
        errors = []
        unknown = sorted(set(config) - set(allowed))
        if unknown:
            errors.append(
                f"Unsupported option(s): {', '.join(unknown)}. Allowed: "
                f"{', '.join(sorted(allowed)) or 'none'}.")
        errors.extend(validator(config))
        return errors

    raise _unknown(kind, identifier)


def component_catalog() -> dict[str, Any]:
    """Everything at once: the full component catalog in ONE payload.

    The bulk query the future interface uses on startup: sources,
    destinations and transformations with their metadata, so one call is
    enough to render every picker and form. JSON-serializable.
    """
    return {
        "sources": available_sources(),
        "destinations": available_destinations(),
        "transformations": available_transformations(),
    }


__all__ = [
    "COMPONENT_KINDS",
    "UnknownComponentError",
    "available_sources",
    "available_destinations",
    "available_transformations",
    "describe_component",
    "component_config_schema",
    "validate_component_config",
    "component_catalog",
]
