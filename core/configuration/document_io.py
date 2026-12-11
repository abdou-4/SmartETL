"""Round-trip YAML document I/O with validation, backups and atomic saves.

Documents are parsed with ``ruamel.yaml`` in round-trip mode so saving
through the interface keeps the comments of the configuration file.
``save_config`` validates the serialized document through the engine's
``etl.validate_config`` BEFORE a byte is written, creates a timestamped
backup of the previous file (backups are never deleted), and writes
ATOMICALLY (temp file in the same directory + fsync + ``os.replace``).
Saving never executes the pipeline.
"""

from __future__ import annotations

import os
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Any
import yaml as pyyaml
from ruamel.yaml import YAML
from ruamel.yaml.comments import CommentedMap
from connectors.base import ConfigError

# The save path validates through the SAME validator the engine and the
# CLI use - there is no second, weaker configuration validation.
import etl

BACKUP_DIR_NAME = "backups"

def _new_yaml() -> YAML:
    """A round-trip YAML parser/emitter tuned to the project's style."""
    parser = YAML(typ="rt")                       # round-trip: keeps comments
    parser.preserve_quotes = True                 # keeps "quoted" scalars
    parser.width = 100                            # no aggressive wrapping
    parser.indent(mapping=2, sequence=4, offset=2)
    return parser

def load_document(config_path: str | Path) -> CommentedMap:
    """Parse the configuration file as a round-trip document (comments kept).

    Raises :class:`ConfigError` for a missing file or invalid YAML - the
    caller decides how to display it. The returned document is a living
    ruamel structure: mutating it keeps the untouched parts (and their
    comments) exactly as they are.
    """
    path = Path(config_path)
    if not path.is_file():
        raise ConfigError(f"Configuration file not found: {path}")
    document = _new_yaml().load(path)
    if not isinstance(document, dict):
        raise ConfigError(
            f"Configuration file {path} must contain a mapping at the top "
            f"level.")
    return document

def dump_document(document: Any) -> str:
    """Serialize a round-trip document to YAML text (no file is written)."""
    from io import StringIO
    buffer = StringIO()
    _new_yaml().dump(document, buffer)
    return buffer.getvalue()

def validate_yaml_text(text: str, config_path: str | Path) -> list[str]:
    """Validate a serialized configuration WITHOUT writing anything.

    Returns an empty list when the configuration is valid; otherwise the
    human-readable error lines (the same ``validate_config`` the engine and
    the CLI use, including the environment-variable availability checks).
    """
    try:
        parsed = pyyaml.safe_load(text)
    except pyyaml.YAMLError as exc:
        return [f"Invalid YAML: {exc}"]
    if parsed is None or not isinstance(parsed, dict):
        return ["The configuration must contain a mapping at the top level."]
    try:
        etl.validate_config(parsed, config_path)
    except ConfigError as exc:
        return [str(exc)]
    return []

def validate_document(document: Any, config_path: str | Path) -> list[str]:
    """Validate the current state of an in-memory document."""
    return validate_yaml_text(dump_document(document), config_path)

def backup_config(config_path: str | Path) -> Path | None:
    """Create a timestamped backup of the current configuration file.

    The backup lives in ``<config dir>/backups/`` as
    ``<name>.backup-YYYYmmdd-HHMMSS.yaml``. Returns ``None`` when there is
    nothing to back up yet. Backups are NEVER deleted by this service.
    """
    path = Path(config_path)
    if not path.is_file():
        return None
    backup_dir = path.parent / BACKUP_DIR_NAME
    backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    backup_path = backup_dir / f"{path.name}.backup-{stamp}{path.suffix}"
    counter = 1
    while backup_path.exists():                   # two saves in one second
        backup_path = backup_dir / (
            f"{path.name}.backup-{stamp}-{counter}{path.suffix}")
        counter += 1
    backup_path.write_bytes(path.read_bytes())
    return backup_path

def atomic_write_text(path: str | Path, text: str) -> None:
    """Write ``text`` to ``path`` atomically (tmp file + fsync + replace).

    The temporary file is created in the SAME directory as the target, so
    ``os.replace`` is atomic on the same filesystem; a failure anywhere
    before the replace leaves the previous file untouched.
    """
    target = Path(path)
    handle = tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=target.parent,
        prefix=f".{target.name}.tmp-", suffix=".yaml", delete=False)
    try:
        with handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(handle.name, target)           # atomic on same filesystem
    except Exception:
        try:
            os.unlink(handle.name)
        except OSError:
            pass
        raise

def save_config(document: Any, config_path: str | Path) -> dict:
    """Validate, back up and atomically save a configuration document.

    Steps (in this strict order):

    1. serialize the document and validate it with the engine's own
       ``validate_config`` - a :class:`ConfigError` is raised and NOTHING is
       written when the proposed configuration is invalid;
    2. back up the current file (when it exists);
    3. write atomically;
    4. return the information the caller reports (backup path, text).

    Saving NEVER executes the pipeline.
    """
    text = dump_document(document)
    errors = validate_yaml_text(text, config_path)
    if errors:
        raise ConfigError(
            "The proposed configuration is invalid - nothing was saved:\n- "
            + "\n- ".join(errors))
    backup_path = backup_config(config_path)
    atomic_write_text(config_path, text)
    return {"backup": str(backup_path) if backup_path else None,
            "config_path": str(config_path)}
