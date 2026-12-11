"""Shared helpers of the configuration service: accessing the ``pipeline``
mapping of a round-trip document and building comment-preserving
mapping nodes for ruamel.yaml.
"""

from __future__ import annotations

from typing import Any
from ruamel.yaml.comments import CommentedMap
from connectors.base import ConfigError

def _pipeline_of(document: Any) -> CommentedMap:
    pipeline = document.get("pipeline")
    if not isinstance(pipeline, dict):
        raise ConfigError(
            "The configuration has no 'pipeline' section - it cannot be "
            "edited through the interface.")
    return pipeline

def _as_commented_mapping(values: dict) -> CommentedMap:
    """A plain dict as a CommentedMap (deterministic key order preserved)."""
    mapping = CommentedMap()
    for key, value in values.items():
        mapping[key] = value
    return mapping

def _harvest_trailing_comments(value) -> list[str]:
    """Comment lines attached below the last entry chain of a mapping.

    ruamel attaches the comments BETWEEN two top-level sections to the last
    entry of the preceding section (recursively into its last nested key).
    When ``set_target`` replaces the target block, these comments would be
    lost - they are harvested here and re-attached to the new target.
    """
    current = value
    while hasattr(current, "ca"):
        keys = list(current.keys())
        if not keys:
            break
        entry = current.ca.items.get(keys[-1])
        if entry is not None and entry[2] is not None:
            tokens = entry[2] if isinstance(entry[2], list) else [entry[2]]
            values = [token.value for token in tokens
                      if hasattr(token, "value")]
            if values and any("#" in text for text in values):
                return values
        current = current.get(keys[-1])
    return []
