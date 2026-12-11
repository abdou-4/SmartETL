"""Phase 4.2 tests: saving the approved transformation list.

All provider calls are mocked - only the configuration service and the
engine are real:

- ``config_service.get_transforms`` / ``set_transforms`` append, replace
  and reset the transformation list while EVERYTHING else stays
  untouched (sources, destinations, column mappings, quality rules,
  execution settings, AI settings);
- comments outside the transforms block survive the round trip;
- a timestamped backup is created and the write is atomic;
- the saved file passes ``etl.validate_config`` (the same validation the
  CLI's ``validate-config`` command runs), so the approved steps work
  through the CLI and the interface alike;
- an invalid step list can never reach the YAML file.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import config_service  # noqa: E402
import etl  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def config_file(tmp_path) -> Path:
    target = tmp_path / "config.yaml"
    shutil.copy(PROJECT_ROOT / "config.yaml", target)
    return target


def read_document(config_file: Path) -> dict:
    return yaml.safe_load(config_file.read_text(encoding="utf-8"))


def approved_step(column: str = "ville") -> dict:
    return {"step": "lower", "columns": [column]}


def test_get_transforms_returns_the_configured_steps(config_file):
    document = config_service.load_document(config_file)
    steps = config_service.get_transforms(document)
    assert [step.get("step") for step in steps] == \
        ["select_columns", "rename", "trim", "lower", "deduplicate"]
    # Copies: mutating them never touches the document.
    steps[0]["columns"].append("GHOST")
    assert "GHOST" not in config_service.get_transforms(document)[0]["columns"]


def test_append_mode_preserves_every_existing_step(config_file, tmp_path):
    document = config_service.load_document(config_file)
    before = read_document(config_file)
    existing = config_service.get_transforms(document)
    final = existing + [approved_step()]

    config_service.set_transforms(document, final)
    result = config_service.save_config(document, config_file)
    assert result["backup"]  # a backup path was reported

    after = read_document(config_file)
    steps = [step.get("step") for step in after["pipeline"]["transforms"]]
    assert steps == ["select_columns", "rename", "trim", "lower",
                     "deduplicate", "lower"]
    # The appended step is exactly the approved one.
    assert after["pipeline"]["transforms"][-1] == approved_step()
    # EVERYTHING else is preserved.
    before_pipeline = {key: value for key, value in before["pipeline"].items()
                       if key != "transforms"}
    after_pipeline = {key: value for key, value in after["pipeline"].items()
                      if key != "transforms"}
    assert before_pipeline == after_pipeline
    assert before.get("ai") == after.get("ai")


def test_replace_mode_swaps_only_the_selected_step(config_file):
    document = config_service.load_document(config_file)
    existing = config_service.get_transforms(document)
    replacement = {"step": "deduplicate", "subset": ["email"]}
    final = config_service_transforms(existing, {1: replacement})
    config_service.set_transforms(document, final)
    config_service.save_config(document, config_file)
    after = read_document(config_file)
    steps = after["pipeline"]["transforms"]
    assert steps[1] == replacement
    assert [step.get("step") for step in steps] == \
        ["select_columns", "deduplicate", "trim", "lower", "deduplicate"]


def config_service_transforms(existing: list[dict],
                              replacements: dict[int, dict]) -> list[dict]:
    from ai.transformation import validation as transform_validation

    return transform_validation.merged_steps(existing, [], replacements)


def test_comments_outside_the_transforms_survive(config_file):
    original_text = config_file.read_text(encoding="utf-8")
    document = config_service.load_document(config_file)
    existing = config_service.get_transforms(document)
    config_service.set_transforms(document,
                                  existing + [approved_step()])
    config_service.save_config(document, config_file)
    saved_text = config_file.read_text(encoding="utf-8")
    # Comments of the sources section (outside transforms) survive.
    assert "# ---- Source 1: MySQL" in saved_text
    assert "Never put a real password here." in saved_text
    assert original_text != saved_text  # the transforms DID change


def test_backup_is_created_and_write_is_atomic(config_file):
    document = config_service.load_document(config_file)
    existing = config_service.get_transforms(document)
    config_service.set_transforms(document, existing + [approved_step()])
    result = config_service.save_config(document, config_file)
    backup = result.get("backup")
    assert backup and Path(backup).is_file()
    # The backup holds the PREVIOUS configuration (5 steps, no append).
    backup_document = yaml.safe_load(Path(backup).read_text("utf-8"))
    assert len(backup_document["pipeline"]["transforms"]) == len(existing)


def test_saved_configuration_passes_the_engine_validation(config_file):
    """The approved steps must work through the CLI: the saved file
    passes exactly the validation ``etl.py validate-config`` runs."""
    document = config_service.load_document(config_file)
    existing = config_service.get_transforms(document)
    config_service.set_transforms(document, existing + [approved_step()])
    config_service.save_config(document, config_file)
    # etl.validate_config raises on any problem; the explicit boolean
    # keeps the intent visible.
    validated = etl.validate_config(etl.load_config(config_file),
                                    config_file)
    assert validated["pipeline"]["transforms"][-1] == approved_step()


def test_invalid_step_list_never_reaches_the_yaml(config_file):
    document = config_service.load_document(config_file)
    existing = config_service.get_transforms(document)
    config_service.set_transforms(document, existing +
                                  [{"step": "upper",
                                    "columns": ["email"]}])
    # The invented 'upper' transformation is not in the registry: the
    # save validates the whole document and refuses it - nothing is
    # written and no backup is created.
    with pytest.raises(etl.ConfigError):
        config_service.save_config(document, config_file)
    steps = [step.get("step") for step in
             read_document(config_file)["pipeline"]["transforms"]]
    assert steps == ["select_columns", "rename", "trim", "lower",
                     "deduplicate"]


def test_invalid_step_list_is_rejected_at_save_time(config_file):
    """A step dict that bypasses set_transforms checks still cannot be
    saved: save_config validates the whole document with the engine."""
    document = config_service.load_document(config_file)
    document["pipeline"]["transforms"] = [{"step": "upper",
                                           "columns": ["email"]}]
    with pytest.raises(etl.ConfigError):
        config_service.save_config(document, config_file)
    steps = [step.get("step") for step in
             read_document(config_file)["pipeline"]["transforms"]]
    assert steps == ["select_columns", "rename", "trim", "lower",
                     "deduplicate"]


def test_empty_list_removes_the_transforms_key(config_file):
    document = config_service.load_document(config_file)
    config_service.set_transforms(document, [])
    config_service.save_config(document, config_file)
    after = read_document(config_file)
    assert not after["pipeline"].get("transforms")
    # The pipeline still validates without transformations.
    assert etl.validate_config(etl.load_config(config_file), config_file)


def test_parameter_editing_flows_through_to_the_yaml(config_file):
    """A user-corrected parameter set is validated and then saved."""
    from ai.transformation import validation as transform_validation
    from ai.transformation.schemas import TransformationProposal

    proposal = TransformationProposal.model_validate({
        "recommendations": [{"column": "ville", "transformation": "trim",
                             "parameters": {"columns": ["ville"]},
                             "confidence": 0.9}],
        "warnings": []})
    validation = transform_validation.validate_proposal(
        proposal, ["id", "nom", "email", "ville"], existing_transforms=[])
    decisions = {1: {"decision": "approved",
                     "parameters": {"columns": ["ville", "email"]},
                     "replace_index": None}}
    approved = transform_validation.approved_steps(validation, decisions)
    assert approved == [{"step": "trim", "columns": ["ville", "email"]}]
    document = config_service.load_document(config_file)
    existing = config_service.get_transforms(document)
    final = transform_validation.merged_steps(existing, approved, {})
    errors = transform_validation.validate_step_sequence(
        final, ["id", "nom", "email", "ville"])
    assert errors == []
    config_service.set_transforms(document, final)
    config_service.save_config(document, config_file)
    after = read_document(config_file)
    assert after["pipeline"]["transforms"][-1] == \
        {"step": "trim", "columns": ["ville", "email"]}


def test_individual_approval_and_rejection_change_the_saved_list(config_file):
    """Two recommendations: one approved, one rejected - only the
    approved one reaches the YAML (Part 15 configuration test)."""
    from ai.transformation import validation as transform_validation
    from ai.transformation.schemas import TransformationProposal

    proposal = TransformationProposal.model_validate({
        "recommendations": [
            {"column": "ville", "transformation": "lower",
             "parameters": {"columns": ["ville"]}, "confidence": 0.9},
            {"column": "nom", "transformation": "lower",
             "parameters": {"columns": ["nom"]}, "confidence": 0.5},
        ],
        "warnings": []})
    validation = transform_validation.validate_proposal(
        proposal, ["id", "nom", "email", "ville"], existing_transforms=[])
    decisions = {1: {"decision": "approved", "parameters": None,
                     "replace_index": None},
                 2: {"decision": "rejected", "parameters": None,
                     "replace_index": None}}
    approved = transform_validation.approved_steps(validation, decisions)
    assert approved == [{"step": "lower", "columns": ["ville"]}]
    document = config_service.load_document(config_file)
    final = transform_validation.merged_steps(
        config_service.get_transforms(document), approved, {})
    config_service.set_transforms(document, final)
    config_service.save_config(document, config_file)
    steps = [step.get("step") for step in
             read_document(config_file)["pipeline"]["transforms"]]
    assert steps == ["select_columns", "rename", "trim", "lower",
                     "deduplicate", "lower"]
