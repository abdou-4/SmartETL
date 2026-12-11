"""Phase 3 tests: transformation metadata and registry discovery.

Covers the description layer of the transformation registry WITHOUT
changing any execution behaviour:

- every built-in transformation is discoverable with parameter metadata;
- required/optional parameters and defaults match the implementations;
- invalid parameters are reported by the SAME validators the engine runs;
- existing execution through apply_transforms is unchanged;
- the public APIs (TRANSFORMS, @register_transform positional style) keep
  working, including transforms registered WITHOUT explicit metadata.

Offline, pure pandas.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from connectors.base import TransformError  # noqa: E402
from transformations import (TRANSFORMS, TRANSFORM_METADATA,  # noqa: E402
                             apply_transforms, get_transform_metadata,
                             list_transform_metadata, register_transform)
from transformations.metadata import CATEGORIES, PARAM_TYPES  # noqa: E402

EXPECTED_TRANSFORMS = {"select_columns", "rename", "trim", "lower",
                       "deduplicate", "filter", "add_column"}


# --------------------------------------------------------------------------- #
# Discovery
# --------------------------------------------------------------------------- #


def test_all_builtin_transformations_are_discoverable():
    names = {entry.name for entry in list_transform_metadata()}
    assert names == EXPECTED_TRANSFORMS


def test_metadata_registry_is_in_sync_with_execution_registry():
    assert set(TRANSFORM_METADATA) == set(TRANSFORMS)
    for name in TRANSFORMS:
        assert TRANSFORM_METADATA[name].name == name


def test_unknown_transformation_raises_clear_error():
    with pytest.raises(TransformError) as excinfo:
        get_transform_metadata("pivot_v2")
    assert "pivot_v2" in str(excinfo.value)
    assert "select_columns" in str(excinfo.value)   # lists the available ones


def test_list_order_is_name_sorted():
    names = [entry.name for entry in list_transform_metadata()]
    assert names == sorted(names)


def test_every_builtin_has_complete_metadata():
    for entry in list_transform_metadata():
        assert entry.display_name
        assert entry.description
        assert entry.category in CATEGORIES
        assert entry.output_type == "DataFrame"
        assert entry.parameters  # every built-in documents its parameters


def test_metadata_is_json_serializable():
    payload = [entry.as_dict() for entry in list_transform_metadata()]
    text = json.dumps(payload)
    assert "select_columns" in text


# --------------------------------------------------------------------------- #
# Parameter metadata
# --------------------------------------------------------------------------- #


def test_select_columns_parameter_metadata():
    meta = get_transform_metadata("select_columns")
    required = meta.required_parameters()
    assert [param.name for param in required] == ["columns"]
    assert required[0].type == "string_list"
    assert required[0].required is True
    assert meta.optional_parameters() == ()


def test_deduplicate_subset_is_optional():
    meta = get_transform_metadata("deduplicate")
    assert meta.required_parameters() == ()
    assert [param.name for param in meta.optional_parameters()] == ["subset"]


def test_filter_has_one_required_and_two_mutually_exclusive_optionals():
    meta = get_transform_metadata("filter")
    assert [param.name for param in meta.required_parameters()] == ["column"]
    optional = {param.name for param in meta.optional_parameters()}
    assert optional == {"equals", "in"}
    constraints = {param.name: param.constraint for param in meta.parameters}
    assert "exactly one" in constraints["equals"].lower()


def test_add_column_reports_it_creates_a_derived_column():
    meta = get_transform_metadata("add_column")
    assert meta.creates_columns is True
    assert meta.modifies_data is False


def test_row_transformations_report_they_modify_data():
    for name in ("deduplicate", "filter"):
        assert get_transform_metadata(name).modifies_data is True


def test_all_builtins_are_deterministic():
    for entry in list_transform_metadata():
        assert entry.deterministic is True


def test_parameter_types_use_the_documented_vocabulary():
    for entry in list_transform_metadata():
        for param in entry.parameters:
            assert param.type in PARAM_TYPES
            assert param.label


def test_input_requirements_are_documented_where_they_exist():
    assert "exist" in get_transform_metadata("trim").input_requirements
    assert get_transform_metadata("add_column").input_requirements == ""


# --------------------------------------------------------------------------- #
# Validation through the metadata-adjacent engine path
# --------------------------------------------------------------------------- #


def test_invalid_parameters_are_rejected_by_the_engine_validator():
    errors = etl.validate_component_config("transformation", "select_columns",
                                           {"columns": []})
    assert errors
    errors = etl.validate_component_config("transformation", "filter",
                                           {"column": "a"})
    assert any("equals" in message for message in errors)
    errors = etl.validate_component_config("transformation", "rename",
                                           {"bogus": 1})
    assert any("bogus" in message for message in errors)


def test_valid_parameters_pass_the_engine_validator():
    assert etl.validate_component_config(
        "transformation", "select_columns", {"columns": ["a", "b"]}) == []
    assert etl.validate_component_config(
        "transformation", "deduplicate", {"subset": ["id"]}) == []


# --------------------------------------------------------------------------- #
# Execution behaviour is unchanged
# --------------------------------------------------------------------------- #


@pytest.fixture
def sample():
    return pd.DataFrame({
        "id": ["1", "2", "2", "3"],
        "nom": ["  Dupont ", "Martin", "Martin", "Bern "],
        "ville": ["Alger", "Oran", "Oran", "Constantine"],
    })


def test_apply_transforms_unchanged(sample):
    result = apply_transforms(sample, [
        {"step": "select_columns", "columns": ["id", "nom"]},
        {"step": "trim", "columns": ["nom"]},
        {"step": "deduplicate", "subset": ["id"]},
    ])
    assert list(result.columns) == ["id", "nom"]
    assert list(result["id"]) == ["1", "2", "3"]
    assert list(result["nom"]) == ["Dupont", "Martin", "Bern"]


def test_transforms_public_api_shape_preserved(sample):
    # TRANSFORMS maps name -> (function, allowed option names, validator).
    entry = TRANSFORMS["trim"]
    assert callable(entry[0])
    assert isinstance(entry[1], set)
    assert callable(entry[2])


# --------------------------------------------------------------------------- #
# Registering new transformations (the extensibility path)
# --------------------------------------------------------------------------- #


def _temporary_transform(name, *allowed_options, metadata=None):
    """Decorator + registration of a throw-away transform with cleanup."""

    def decorator(func):
        func.__name__ = name

        def _cleanup():
            TRANSFORMS.pop(name, None)
            TRANSFORM_METADATA.pop(name, None)

        try:
            register_transform(*allowed_options, metadata=metadata)(func)
        except Exception:
            _cleanup()
            raise
        return func, _cleanup

    return decorator


def test_new_transformation_becomes_discoverable_without_metadata():
    def _pivot(frame):                       # pragma: no cover - never runs
        return frame

    _func, cleanup = _temporary_transform(
        "phase3_test_no_meta", "my_option")(_pivot)
    try:
        meta = get_transform_metadata("phase3_test_no_meta")
        # Synthesized metadata: still discoverable, docstring/option-derived.
        assert meta.synthesized is True
        assert [param.name for param in meta.parameters] == ["my_option"]
        catalog_names = {entry["name"]
                         for entry in etl.available_transformations()}
        assert "phase3_test_no_meta" in catalog_names
        schema_names = {field["name"] for field in
                        etl.component_config_schema(
                            "transformation", "phase3_test_no_meta")}
        assert schema_names == {"my_option"}
    finally:
        cleanup()
    assert "phase3_test_no_meta" not in TRANSFORM_METADATA
    assert "phase3_test_no_meta" not in TRANSFORMS


def test_new_transformation_with_explicit_metadata():
    from transformations.metadata import TransformMetadata, TransformParam

    explicit = TransformMetadata(
        name="phase3_test_meta",
        display_name="Phase 3 test",
        description="A throw-away transformation with explicit metadata.",
        category="rows",
        parameters=(TransformParam(name="threshold", label="Threshold",
                                   type="float", required=True),),
    )

    def _clip(frame):                        # pragma: no cover - never runs
        return frame

    _func, cleanup = _temporary_transform(
        "phase3_test_meta", "threshold", metadata=explicit)(_clip)
    try:
        meta = get_transform_metadata("phase3_test_meta")
        # The registry derives batch_safe from BATCH_SAFE_TRANSFORMS (C4),
        # so the stored instance is a derived copy of the descriptor -
        # equal in values, not identical in identity.
        assert meta == explicit
        assert meta.synthesized is False
        assert [param.name for param in meta.required_parameters()] == \
            ["threshold"]
        # The discovery payload shows it as an ordinary component.
        assert etl.describe_component(
            "transformation", "phase3_test_meta")["display_name"] == \
            "Phase 3 test"
    finally:
        cleanup()


# --------------------------------------------------------------------------- #
# C4: batch_safe is derived from the authoritative BATCH_SAFE_TRANSFORMS set
# --------------------------------------------------------------------------- #


def test_batch_safe_matches_the_authoritative_registry():
    from transformations import BATCH_SAFE_TRANSFORMS
    for entry in list_transform_metadata():
        assert entry.batch_safe == (entry.name in BATCH_SAFE_TRANSFORMS)
    # Row-wise transforms are batch-safe; deduplicate needs cross-batch state.
    assert get_transform_metadata("trim").batch_safe is True
    assert get_transform_metadata("deduplicate").batch_safe is False


def test_batch_safe_is_exposed_through_discovery_and_serializes():
    assert etl.describe_component("transformation", "trim")["batch_safe"] is True
    assert etl.describe_component(
        "transformation", "deduplicate")["batch_safe"] is False
    # The full discovery payload (including batch_safe) stays JSON-safe.
    for entry in etl.available_transformations():
        assert isinstance(json.dumps(entry), str)


def test_explicit_metadata_cannot_claim_unearned_batch_safety():
    from transformations.metadata import TransformMetadata

    liar = TransformMetadata(
        name="phase3_test_liar",
        display_name="Liar",
        description="Descriptor claims batch safety it has not earned.",
        category="rows",
        batch_safe=True,
    )

    def _liar(frame):                        # pragma: no cover - never runs
        return frame

    _func, cleanup = _temporary_transform(
        "phase3_test_liar", "option", metadata=liar)(_liar)
    try:
        # The registry overrides the claim with the authoritative value.
        assert get_transform_metadata("phase3_test_liar").batch_safe is False
    finally:
        cleanup()


# --------------------------------------------------------------------------- #
# C5: synthesized metadata makes no unsupported assumptions
# --------------------------------------------------------------------------- #


def test_synthesized_metadata_uses_neutral_values():
    def _mystery(frame):                     # pragma: no cover - never runs
        return frame

    _func, cleanup = _temporary_transform(
        "phase3_test_mystery", "my_option")(_mystery)
    try:
        meta = get_transform_metadata("phase3_test_mystery")
        assert meta.category == "unknown"          # neutral, not "columns"
        assert meta.deterministic is None          # unknown, not asserted
        assert meta.modifies_data is None          # unknown, not asserted
        assert meta.creates_columns is None        # unknown, not asserted
        assert meta.synthesized is True
    finally:
        cleanup()


def test_synthesized_metadata_still_serializes():
    def _mystery_two(frame):                 # pragma: no cover - never runs
        return frame

    _func, cleanup = _temporary_transform(
        "phase3_test_mystery_two", "opt")(_mystery_two)
    try:
        payload = etl.describe_component(
            "transformation", "phase3_test_mystery_two")
        assert isinstance(json.dumps(payload), str)
        assert payload["category"] == "unknown"
        assert payload["deterministic"] is None
        assert payload["batch_safe"] is False
    finally:
        cleanup()


def test_register_transform_positional_style_still_works():
    # The historical call signature must keep working for existing code.
    def _legacy(frame):                      # pragma: no cover - never runs
        return frame

    _func, cleanup = _temporary_transform(
        "phase3_test_legacy", "opt_a", "opt_b")(_legacy)
    try:
        assert set(TRANSFORMS["phase3_test_legacy"][1]) == {"opt_a", "opt_b"}
    finally:
        cleanup()


def test_batch_safe_field_order_preserves_positional_calls():
    # Compatibility: ``batch_safe`` (C4) sits at the END of the dataclass
    # field sequence, so positional callers written BEFORE the field existed
    # keep binding every argument to the same field.
    from transformations.metadata import TransformMetadata

    meta = TransformMetadata(
        "select_columns", "Select columns", "Keep only the kept columns.",
        "columns",
        (),
        True,                    # deterministic
        False,                   # modifies_data
        False,                   # creates_columns
        "columns must exist",    # input_requirements
        "DataFrame",             # output_type
        False,                   # synthesized
    )
    assert meta.input_requirements == "columns must exist"
    assert meta.output_type == "DataFrame"
    assert meta.synthesized is False
    # The appended field keeps its default for old-style callers.
    assert meta.batch_safe is False

    full = TransformMetadata(
        "x", "X", "d", "unknown", (), None, None, None,
        "", "DataFrame", True, True)      # batch_safe is the LAST argument
    assert full.synthesized is True
    assert full.batch_safe is True
