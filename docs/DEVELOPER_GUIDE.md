# SmartETL Developer Guide — adding a connector or a transformation

This guide walks through the two everyday extension tasks. Both follow
the same rule: **implement the contract, register it once** - the engine,
the CLI, the discovery APIs and the future interface pick it up
automatically. You never modify the ETL engine, and you never write
component-specific interface form code.

---

## 1. Adding a source connector

A source connector is a class implementing the `SourceConnector` contract
(`connectors/base.py`), registered once in `connectors/registry.py`.

### 1.1 Implement the connector

Create `connectors/sources/<name>_source.py`:

```python
"""One-line description of the new source."""
from __future__ import annotations

from typing import Any, Callable
from pathlib import Path

import pandas as pd

from connectors.base import (ExtractionResult, ExtractError, SourceConnector,
                             SourceMetadata)


class ExampleSourceConnector(SourceConnector):
    """Reads records from ... (shown on the connector cards)."""

    # ---- identity (required) ------------------------------------------- #
    type_name = "example"            # the YAML 'type:' value - STABLE
    display_name = "Example"
    description = "Read structured records from an example system."
    version = "1.0.0"                # the connector's own semantic version

    # ---- configuration contract (required) ------------------------------ #
    required_options = frozenset({"path"})           # must be present
    optional_options = frozenset({"encoding"})       # typos are rejected

    # ---- capability declarations (honesty contract) --------------------- #
    supports_batching = False        # True only if iter_batches is implemented
    supports_incremental = False     # True only if extract_incremental is
    # sensitive_options = frozenset({"dsn"})  # when a value is a credential

    # ---- declarative form fields (the future interface renders these) --- #
    config_form = (
        {"key": "path", "label": "File path", "kind": "path",
         "help": "Relative paths resolve against the config file."},
        {"key": "encoding", "label": "Encoding", "kind": "text",
         "default": "utf-8"},
    )

    def validate_config(self, source: dict) -> list[str]:
        """Return human-readable errors ([] = accepted). Never raise for
        configuration problems - validate-config reports them all at once."""
        return []

    def normalize_config(self, source: dict,
                         base_dir: Path | None = None,
                         expand: Callable[[Any, str], Any] | None = None) -> dict:
        """Return a copy with defaults filled in / paths resolved.
        Never mutate the input."""
        return dict(source)

    def extract(self, source: dict) -> ExtractionResult:
        """Read the full dataset; raise an ExtractError subclass when the
        source cannot be read."""
        raise NotImplementedError

    def get_metadata(self, source: dict) -> SourceMetadata:
        """Report availability/columns WITHOUT raising (offline sources
        must never break a page)."""
        raise NotImplementedError

    def preview(self, source: dict, limit: int = 10) -> pd.DataFrame:
        """Return at most `limit` records, read-only."""
        raise NotImplementedError
```

Rules:

- capabilities are DERIVED from your declarations - do not claim
  `supports_batching = True` without implementing `iter_batches`;
- keep the connector stateless; manage resources per call;
- never import `etl`, Streamlit or the `ui` package;
- mark credential-valued options (`dsn`, `uri`, ...) in
  `sensitive_options` - metadata marks the field so interfaces mask it.

### 1.2 Register it

In `connectors/registry.py`:

```python
from connectors.sources.example_source import ExampleSourceConnector
...
register_source(ExampleSourceConnector)
```

That single call makes the type valid in YAML, discoverable by
`validate-config`, listed by `list_source_metadata()` /
`available_sources()`, and rendered by the Connections page.

### 1.3 Test it

Add `tests/test_example_source.py` (offline fixtures; never touch real
servers) covering: config validation, extraction, metadata, preview - and
assert your metadata/capabilities if they matter for the interface.

---

## 2. Adding a destination connector

Same pattern with `DestinationConnector`
(`connectors/destinations/<name>_target.py`):

- implement `test_connection`, `inspect_destination`, `load`
  (and `load_batches` only if you set `supports_batch_loading = True`);
- declare EXACTLY the load modes you implement and test:
  `supported_load_modes = frozenset({"append", "refresh"})` plus
  `default_load_mode` - the engine refuses every other mode before
  touching the destination;
- set `transactional_loads = True` only when a failed load rolls back and
  leaves the previous content intact;
- declare `version = "1.0.0"` (or your connector's own semantic version) -
  the registration validation reports an empty version;
- a replacement-style load must leave the previous content intact on
  failure;
- register with `register_destination(...)`.

## 3. Adding a transformation

Transformations live in `transformations/registry.py` and are registered
with `@register_transform`.

```python
from transformations.metadata import TransformMetadata, TransformParam

def _check_round_params(parameters: dict) -> list[str]:
    """Validate the step's parameters at configuration time."""
    errors = []
    column = parameters.get("column")
    if not isinstance(column, str) or not column.strip():
        errors.append("'column' is required and must be a non-empty string.")
    digits = parameters.get("digits", 0)
    if not isinstance(digits, int) or digits < 0:
        errors.append("'digits' must be a non-negative integer.")
    return errors

_ROUND_METADATA = TransformMetadata(
    name="round",
    display_name="Round numbers",
    description="Round the numeric values of the given column.",
    category="columns",
    parameters=(
        TransformParam(name="column", label="Column", type="string",
                       required=True,
                       constraint="A non-empty string naming an existing column."),
        TransformParam(name="digits", label="Digits", type="int",
                       required=False, default=0,
                       constraint="A non-negative integer."),
    ),
    deterministic=True,
    modifies_data=True,
    creates_columns=False,
    input_requirements="The configured column must exist in the incoming DataFrame.",
)

@register_transform("column", "digits", validate=_check_round_params,
                   metadata=_ROUND_METADATA)
def round_values(frame: pd.DataFrame, column: Any = None,
                 digits: Any = None) -> pd.DataFrame:
    """Round the numeric values of the given column."""
    ...
```

Rules:

- the first decorator arguments are the ALLOWED OPTION names - any other
  key in a YAML step is rejected by `validate-config` before a run;
- the validator returns messages ([] = valid); it runs at configuration
  time AND inside `apply_transforms`;
- write explicit `metadata=` (display name, category, parameter
  descriptors, deterministic/modifies/creates flags). If you omit it, the
  registry synthesizes a minimal entry with NEUTRAL values (category
  `"unknown"`, behaviour flags `None` - no unsupported assumptions) -
  discoverable, but with less helpful parameter descriptions. The
  `batch_safe` flag is always DERIVED by the registry from
  `BATCH_SAFE_TRANSFORMS`; a descriptor cannot claim batch safety the
  batch executor does not implement;
- do not import Streamlit or the interface; do not create a second
  execution path - `apply_transforms` is the only executor.

## 4. Verify your extension

```bash
uv run pytest -q                                        # full suite
uv run python -c "import etl; print(etl.validate_registrations())"
uv run python -c "import etl, json; \
    print(json.dumps(etl.describe_component('source', 'example'), indent=2))"
uv run python etl.py validate-config --config config.yaml
```

`validate_registrations()` returning `[]` means your identity/version/form
declarations are complete and consistent.

## 5. Configuration format changes

If you ever CHANGE the configuration format:

1. bump `CURRENT_VERSION` in `core/configuration/schema.py`;
2. register an explicit migration step
   (`register_migration(from, to, function)`) that returns a NEW document;
3. keep legacy configurations loading unchanged (a missing `version` key
   is always the legacy format);
4. never rewrite user files during loading/validation - migration is an
   explicit, caller-driven step;
5. add tests to `tests/test_config_versioning.py` covering the new step
   and the compatibility of the old one.
