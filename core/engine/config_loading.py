"""YAML configuration loading and ``${VAR}`` environment expansion.

``load_config`` reads the YAML file with ``yaml.safe_load`` (never
``yaml.load``) and ``_expand_env`` replaces ``${VAR}`` placeholders from
the environment; a missing variable is a configuration error, not a
silent passthrough.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any
import yaml
# Phase 3.1: source and destination connectors live in the
# connectors/ package; the engine resolves them through the
# registries.
from connectors.base import ConfigError

# Pattern of an environment variable placeholder, e.g. ${MYSQL_DSN}.
_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")

def _expand_env(value: Any, context: str) -> Any:
    """Replace ``${VAR}`` placeholders with the value of the environment variable.

    A missing (or empty) variable is a configuration error: it usually means the
    user forgot to export it, and silently keeping the literal ``${VAR}`` would
    produce a very confusing database error later.
    """
    if not isinstance(value, str):
        return value

    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if not os.environ.get(name):
            raise ConfigError(
                f"Environment variable '{name}' used in {context} is not set. "
                f"Put it in the project's .env file (created automatically) "
                f"or export it before running."
            )
        return os.environ[name]

    return _ENV_PATTERN.sub(replace, value)

def load_config(config_path: str | Path) -> dict:
    """Read the YAML file and return it as a dictionary.

    ``yaml.safe_load`` is used on purpose: it never executes arbitrary Python
    objects, unlike the unsafe ``yaml.load``.
    """
    path = Path(config_path)
    if not path.is_file():
        raise ConfigError(
            f"Configuration file not found: {path}. "
            f"Use --config to point to an existing YAML file."
        )

    try:
        with path.open("r", encoding="utf-8") as handle:
            config = yaml.safe_load(handle)
    except yaml.YAMLError as exc:
        raise ConfigError(f"Invalid YAML in {path}: {exc}") from exc

    if config is None:
        raise ConfigError(f"Configuration file {path} is empty.")
    if not isinstance(config, dict):
        raise ConfigError(
            f"Configuration file {path} must contain a mapping at the top level, "
            f"got {type(config).__name__}."
        )
    return config
