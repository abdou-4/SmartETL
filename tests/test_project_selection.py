"""Phase 4 Stage 2 tests: the explicit project/configuration selection.

The Project Settings page must let the user open an existing SmartETL
YAML configuration SAFELY and EXPLICITLY:

- the picker is restricted to the project root (top-level YAML) and the
  ``examples/`` subtree; files outside are never offered;
- open candidates are resolved and checked FIRST: ``..`` traversal and
  symlink escapes resolve outside the root and are rejected;
- loading goes through ``config_service.load_document`` and validation
  through the authoritative ``etl.validate_config`` pathway;
- the file is NEVER written (no save, no normalization, no migration,
  no backup) - the on-disk bytes stay identical;
- the active context switches ONLY after load AND validation succeeded
  (Stage 1 mechanism, which resets configuration-dependent state);
- on ANY failure the previous active configuration and the previous
  project's session state stay exactly as they were, and the error is
  display-safe.

Offline, bare-mode Streamlit session state plus a throwaway project root
(monkeypatched ``PROJECT_ROOT`` of the page module) - no server, no
database, no real project file is ever modified.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

import pytest
import streamlit as st
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ui import state as ui_state  # noqa: E402
import ui.pages.project_settings as project_settings  # noqa: E402
from ui.pages.project_settings import (  # noqa: E402
    ConfigSelectionError,
    discover_yaml_configs,
    is_permitted_config_location,
    is_permitted_config_path,
    open_config,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = PROJECT_ROOT / "config.yaml"
REAL_EXAMPLE = (PROJECT_ROOT / "examples" / "university_dw"
                / "university_dw.yaml")


# --------------------------------------------------------------------------- #
# Helpers and fixtures
# --------------------------------------------------------------------------- #

def _clear_all() -> None:
    for key in list(st.session_state.keys()):
        del st.session_state[key]


def _valid_config_text(csv_path: Path) -> str:
    """A minimal VALID SmartETL configuration (legacy single pipeline)."""
    return yaml.safe_dump({
        "pipeline": {
            "name": "demo",
            "sources": [{"name": "s", "type": "csv", "path": str(csv_path)}],
            "target": {"type": "parquet",
                       "path": str(csv_path.parent / "out.parquet")},
        },
    }, sort_keys=False)


@pytest.fixture(autouse=True)
def _clean_session():
    """Bare-mode ``st.session_state`` persists across tests in a process:
    start (and leave) every test with a clean, default session."""
    _clear_all()
    if ui_state.CONFIG_PATH != DEFAULT_CONFIG:
        ui_state.CONFIG_PATH = DEFAULT_CONFIG
    yield
    _clear_all()
    if ui_state.CONFIG_PATH != DEFAULT_CONFIG:
        ui_state.CONFIG_PATH = DEFAULT_CONFIG


@pytest.fixture
def fake_root(tmp_path, monkeypatch) -> Path:
    """A throwaway project root with the SAME shape as the real one:
    a top-level ``config.yaml``, an ``examples/`` subtree with a valid
    project configuration, plus invalid, non-YAML and outside files.
    ``PROJECT_ROOT`` of the page module is redirected to it, so no test
    can ever touch the real repository files through the open workflow."""
    root = tmp_path / "smartetl_root"
    (root / "examples" / "demo").mkdir(parents=True)
    (root / "data").mkdir()

    (root / "data" / "in.csv").write_text("id\n1\n", encoding="utf-8")
    csv_path = root / "data" / "in.csv"
    (root / "config.yaml").write_text(_valid_config_text(csv_path),
                                      encoding="utf-8")
    (root / "examples" / "demo" / "demo.yaml").write_text(
        _valid_config_text(csv_path), encoding="utf-8")
    # Invalid YAML (does not even parse).
    (root / "examples" / "demo" / "broken.yaml").write_text(
        "pipeline: [this is: not: valid\n", encoding="utf-8")
    # Valid YAML that FAILS engine validation (no pipeline name).
    (root / "examples" / "demo" / "invalid_schema.yaml").write_text(
        yaml.safe_dump({"pipeline": {"sources": [], "target": None}},
                       sort_keys=False),
        encoding="utf-8")
    # Non-configuration files that discovery must never offer.
    (root / "README.md").write_text("not a configuration", encoding="utf-8")
    (root / "examples" / "demo" / "notes.txt").write_text(
        "not a configuration", encoding="utf-8")
    (root / "examples" / "demo" / ".hidden").mkdir()
    (root / "examples" / "demo" / ".hidden" / "hidden.yaml").write_text(
        _valid_config_text(csv_path), encoding="utf-8")
    (root / "examples" / "demo" / "__pycache__").mkdir()
    (root / "examples" / "demo" / "__pycache__" / "junk.yaml").write_text(
        _valid_config_text(csv_path), encoding="utf-8")
    # A genuinely openable configuration OUTSIDE the project root.
    (tmp_path / "outside").mkdir()
    (tmp_path / "outside" / "real.yaml").write_text(
        _valid_config_text(csv_path), encoding="utf-8")
    # Configuration-shaped files in NON-permitted locations inside the
    # project root (docs/, tests/, arbitrary nested directories). They
    # would be OPENABLE if the location policy were wrong - which is
    # exactly what the rejection tests below verify.
    (root / "docs").mkdir()
    (root / "docs" / "note.yaml").write_text(_valid_config_text(csv_path),
                                              encoding="utf-8")
    (root / "tests").mkdir()
    (root / "tests" / "fixtures.yaml").write_text(
        _valid_config_text(csv_path), encoding="utf-8")
    (root / "logs").mkdir()
    (root / "logs" / "nested.yaml").write_text(_valid_config_text(csv_path),
                                               encoding="utf-8")

    monkeypatch.setattr(project_settings, "PROJECT_ROOT", root)
    return root


def _populate_all_states() -> dict:
    """Create (and mark) every configuration-dependent state object."""
    created = {
        "pipeline": ui_state.get_state(),
        "multi_flow": ui_state.get_multi_flow_state(),
        "quality": ui_state.get_quality_state(),
        "quality_flow": ui_state.get_quality_state("dim_clients"),
        "aqa": ui_state.get_quality_ai_state(),
        "mapping": ui_state.get_mapping_state(),
        "mapping_flow": ui_state.get_mapping_state("staging"),
        "ata": ui_state.get_transformation_state(),
        "ata_flow": ui_state.get_transformation_state("staging"),
    }
    for key, value in created.items():
        value["_touched"] = key
    # The Flow Editor namespace (unsaved drafts, flow selection and
    # flow-dependent widget state) is configuration-dependent too
    # (Stage 4 follow-up C2).
    created["fe_draft"] = {"steps": [{"step": "trim"}], "version": 2}
    st.session_state["fe_transform_draft::abc123def456_flow_alpha"] = \
        created["fe_draft"]
    st.session_state["fe_flow_selection"] = "flow_alpha"
    st.session_state["fe_step_abc123def456_flow_alpha_0_0_column"] = "id"
    return created


# --------------------------------------------------------------------------- #
# Discovery
# --------------------------------------------------------------------------- #

def test_discovery_finds_the_root_and_example_configurations(fake_root):
    configs = discover_yaml_configs()
    names = [project_settings.config_display_label(path) for path in configs]
    assert "config.yaml" in names
    assert "examples/demo/demo.yaml" in names
    # Invalid or non-configuration files are offered too (opening them is
    # rejected by the workflow), but tooling output is never listed.
    assert "examples/demo/broken.yaml" in names
    assert all(not name.endswith("notes.txt") for name in names)
    assert all(not name.endswith("README.md") for name in names)


def test_discovery_offers_yml_and_yaml_and_is_sorted(fake_root):
    (fake_root / "alt.yml").write_text(
        (fake_root / "config.yaml").read_text(encoding="utf-8"),
        encoding="utf-8")
    configs = discover_yaml_configs()
    names = [project_settings.config_display_label(path) for path in configs]
    assert "alt.yml" in names
    assert names == sorted(names)


def test_discovery_excludes_files_outside_the_permitted_directories(
        fake_root, tmp_path):
    configs = discover_yaml_configs()
    resolved = {str(path) for path in configs}
    # The file outside the project root is never offered ...
    assert str((tmp_path / "outside" / "real.yaml").resolve()) not in resolved
    # ... and everything offered resolves INSIDE the project root.
    for path in resolved:
        assert is_permitted_config_path(path)


def test_discovery_excludes_hidden_backup_and_cache_directories(fake_root):
    names = [project_settings.config_display_label(path)
             for path in discover_yaml_configs()]
    assert not any(".hidden" in name for name in names)
    assert not any("__pycache__" in name for name in names)
    assert not any("/backups/" in name for name in names)


def test_discovery_does_not_offer_symlink_escapes(fake_root, tmp_path):
    # A symlink INSIDE the examples/ subtree pointing OUTSIDE the root.
    link = fake_root / "examples" / "demo" / "escape.yaml"
    link.symlink_to(tmp_path / "outside" / "real.yaml")
    names = [project_settings.config_display_label(path)
             for path in discover_yaml_configs()]
    assert "examples/demo/escape.yaml" not in names


def test_real_repository_discovery_is_offered_and_relative():
    """Against the REAL repository: the two documented configuration
    locations are discovered (read-only - nothing is opened)."""
    names = [project_settings.config_display_label(path)
             for path in discover_yaml_configs()]
    assert "config.yaml" in names
    assert "examples/university_dw/university_dw.yaml" in names


# --------------------------------------------------------------------------- #
# Path policy (traversal and symlink escapes)
# --------------------------------------------------------------------------- #

def test_is_permitted_config_path_rejects_traversal(fake_root, tmp_path):
    outside = tmp_path / "outside" / "real.yaml"
    assert not is_permitted_config_path(fake_root / "examples" / "demo"
                                        / ".." / ".." / ".." / "outside"
                                        / "real.yaml")
    assert not is_permitted_config_path(outside)
    assert not is_permitted_config_path(fake_root / "README.md")
    assert not is_permitted_config_path(fake_root / "examples" / "demo")
    # A symlink INSIDE the root pointing at a file INSIDE the root is fine.
    inner_link = fake_root / "examples" / "demo" / "inner.yaml"
    inner_link.symlink_to(fake_root / "examples" / "demo" / "demo.yaml")
    assert is_permitted_config_path(inner_link)


def test_open_config_rejects_traversal_outside_the_project_root(
        fake_root, tmp_path):
    st.session_state[ui_state.ACTIVE_CONFIG_KEY] = str(fake_root
                                                       / "config.yaml")
    escape_path = (fake_root / "examples" / "demo" / ".." / ".." / ".."
                   / "outside" / "real.yaml")
    with pytest.raises(ConfigSelectionError) as excinfo:
        open_config(escape_path)
    assert "outside the permitted" in str(excinfo.value)
    # The active context is unchanged.
    assert ui_state.active_config_path() == (fake_root / "config.yaml")


def test_open_config_rejects_symlink_escapes(fake_root, tmp_path):
    st.session_state[ui_state.ACTIVE_CONFIG_KEY] = str(fake_root
                                                       / "config.yaml")
    link = fake_root / "examples" / "demo" / "escape.yaml"
    link.symlink_to(tmp_path / "outside" / "real.yaml")
    with pytest.raises(ConfigSelectionError) as excinfo:
        open_config(link)
    assert "outside the permitted" in str(excinfo.value)
    assert ui_state.active_config_path() == (fake_root / "config.yaml")


def test_open_config_rejects_non_yaml_and_missing_files(fake_root):
    with pytest.raises(ConfigSelectionError) as not_yaml:
        open_config(fake_root / "README.md")
    assert "Not a YAML configuration" in str(not_yaml.value)
    with pytest.raises(ConfigSelectionError) as missing:
        open_config(fake_root / "examples" / "demo" / "nope.yaml")
    assert "not found" in str(missing.value)
    assert ui_state.ACTIVE_CONFIG_KEY not in st.session_state


# --------------------------------------------------------------------------- #
# The explicit open workflow
# --------------------------------------------------------------------------- #

def test_open_config_switches_the_active_path_after_success(fake_root):
    target = fake_root / "examples" / "demo" / "demo.yaml"
    opened = open_config(target)
    assert opened == target.resolve()
    assert ui_state.active_config_path() == target.resolve()


def test_open_config_rejects_invalid_yaml_and_keeps_the_previous_context(
        fake_root):
    _populate_all_states()
    st.session_state[ui_state.ACTIVE_CONFIG_KEY] = str(fake_root
                                                       / "config.yaml")
    before_states = dict(ui_state.get_state())
    broken_before = (fake_root / "examples" / "demo" / "broken.yaml"
                     ).read_bytes()

    with pytest.raises(ConfigSelectionError) as excinfo:
        open_config(fake_root / "examples" / "demo" / "broken.yaml")

    assert ui_state.active_config_path() == (fake_root / "config.yaml")
    # The previous project's state objects survive UNCHANGED.
    state = ui_state.get_state()
    assert state["_touched"] == "pipeline"
    for key, value in before_states.items():
        assert state[key] == value
    # ... and the rejected file itself was never modified.
    assert (fake_root / "examples" / "demo" / "broken.yaml"
            ).read_bytes() == broken_before


def test_open_config_rejects_invalid_configurations_and_keeps_the_previous_context(
        fake_root):
    """Valid YAML that FAILS the authoritative engine validation is
    rejected as well - the context switch happens only after validation."""
    _populate_all_states()
    st.session_state[ui_state.ACTIVE_CONFIG_KEY] = str(fake_root
                                                       / "config.yaml")

    with pytest.raises(ConfigSelectionError) as excinfo:
        open_config(fake_root / "examples" / "demo" / "invalid_schema.yaml")

    # The engine's validation message survives (sanitized) so the user can
    # fix the configuration - without any credentials in it.
    assert "Invalid configuration" in str(excinfo.value)
    assert ui_state.active_config_path() == (fake_root / "config.yaml")
    assert ui_state.get_state()["_touched"] == "pipeline"
    assert ui_state.get_quality_state("dim_clients")["_touched"] == \
        "quality_flow"


def test_open_config_leaves_the_file_byte_identical(monkeypatch):
    """Opening NEVER writes: the real shipped example configuration is
    byte-identical after a successful open, and no backup directory
    appears next to it. The example's DSN placeholders are expanded by
    the validator only in memory - they are provided here as inert
    placeholders (no connection is ever made; validation is offline)."""
    monkeypatch.setenv("UNIV_MYSQL_DSN",
                       "mysql://example:example@localhost:3306/univ")
    monkeypatch.setenv("UNIV_POSTGRES_DSN",
                       "postgresql://example:example@localhost:5432/univ")
    monkeypatch.setenv("UNIV_MONGO_URI", "mongodb://localhost:27017")
    before = REAL_EXAMPLE.read_bytes()
    opened = open_config(REAL_EXAMPLE)
    assert opened == REAL_EXAMPLE.resolve()
    assert REAL_EXAMPLE.read_bytes() == before
    assert not (REAL_EXAMPLE.parent / "backups").exists()
    assert ui_state.active_config_path() == REAL_EXAMPLE.resolve()


def test_open_config_leaves_the_root_config_yaml_byte_identical(fake_root):
    """The same guarantee for the DEFAULT configuration: opening another
    project never touches the previous (root) configuration."""
    before = (fake_root / "config.yaml").read_bytes()
    open_config(fake_root / "examples" / "demo" / "demo.yaml")
    assert (fake_root / "config.yaml").read_bytes() == before


def test_successful_switch_clears_configuration_dependent_state(fake_root):
    created = _populate_all_states()

    open_config(fake_root / "examples" / "demo" / "demo.yaml")

    for base in ui_state.CONFIG_DEPENDENT_STATE_KEYS:
        for key in (base, f"{base}::flow::x"):
            assert key not in st.session_state
    # The Flow Editor namespace is dropped with everything else (C2).
    assert "fe_transform_draft::abc123def456_flow_alpha" \
        not in st.session_state
    assert "fe_flow_selection" not in st.session_state
    assert "fe_step_abc123def456_flow_alpha_0_0_column" \
        not in st.session_state
    fresh = ui_state.get_state()
    assert fresh is not created["pipeline"]
    assert "_touched" not in fresh
    assert fresh["run_state"] == "idle"
    assert ui_state.get_quality_state("dim_clients") is not \
        created["quality_flow"]


# --------------------------------------------------------------------------- #
# The page: explicit action, never an automatic switch
# --------------------------------------------------------------------------- #

def _run_page():
    from streamlit.testing.v1 import AppTest

    def page_under_test():
        import app as app_module
        app_module.render_project_settings_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    return at


def test_page_renders_the_active_configuration_and_the_picker(fake_root):
    at = _run_page()
    assert not at.exception
    # The picker offers the discovered configurations as RELATIVE labels.
    labels = [option for option in at.selectbox[0].options]
    assert any(label.endswith("examples/demo/demo.yaml") for label in labels)
    assert any(label.endswith("config.yaml") for label in labels)


def test_page_selection_alone_never_switches_the_project(fake_root):
    at = _run_page()
    assert not at.exception
    target = str((fake_root / "examples" / "demo" / "demo.yaml").resolve())
    label = project_settings.config_display_label(target)
    at.selectbox[0].select(label).run()
    # Selecting is a PREVIEW action: no active-configuration key is set.
    assert ui_state.ACTIVE_CONFIG_KEY not in at.session_state


def test_page_open_button_switches_explicitly_and_reports_success(fake_root):
    at = _run_page()
    target = fake_root / "examples" / "demo" / "demo.yaml"
    at.selectbox[0].select(
        project_settings.config_display_label(str(target))).run()
    at.button[0].click().run()
    assert not at.exception
    assert at.session_state[ui_state.ACTIVE_CONFIG_KEY] == \
        str(target.resolve())


def test_page_open_failure_reports_an_error_and_keeps_the_context(fake_root):
    at = _run_page()
    at.selectbox[0].select(
        project_settings.config_display_label(
            str(fake_root / "examples" / "demo" / "broken.yaml"))).run()
    at.button[0].click().run()
    assert not at.exception
    # The previous context is untouched: no active-configuration key was
    # stored (the default config.yaml of the fake root is used directly
    # through CONFIG_PATH semantics), and the page shows the error.
    assert ui_state.ACTIVE_CONFIG_KEY not in at.session_state
    assert at.error


# --------------------------------------------------------------------------- #
# Stage 2 follow-up (C1): the EXACT permitted configuration locations
# --------------------------------------------------------------------------- #

def test_open_config_rejects_yaml_under_docs(fake_root):
    """docs/ is NOT a permitted configuration location - even a perfectly
    valid configuration there is refused, and the context stays put."""
    st.session_state[ui_state.ACTIVE_CONFIG_KEY] = str(fake_root
                                                       / "config.yaml")
    with pytest.raises(ConfigSelectionError) as excinfo:
        open_config(fake_root / "docs" / "note.yaml")
    assert "outside the permitted" in str(excinfo.value)
    assert ui_state.active_config_path() == (fake_root / "config.yaml")


def test_open_config_rejects_yaml_under_tests(fake_root):
    """tests/ is NOT a permitted configuration location either."""
    st.session_state[ui_state.ACTIVE_CONFIG_KEY] = str(fake_root
                                                       / "config.yaml")
    with pytest.raises(ConfigSelectionError) as excinfo:
        open_config(fake_root / "tests" / "fixtures.yaml")
    assert "outside the permitted" in str(excinfo.value)
    assert ui_state.active_config_path() == (fake_root / "config.yaml")
    assert ui_state.get_state()["run_state"] == "idle"


def test_open_config_rejects_arbitrary_nested_root_directories(fake_root):
    """Only top-level root files and the examples/ subtree are permitted:
    any other nested project-root directory (logs/ here) is refused."""
    st.session_state[ui_state.ACTIVE_CONFIG_KEY] = str(fake_root
                                                       / "config.yaml")
    with pytest.raises(ConfigSelectionError):
        open_config(fake_root / "logs" / "nested.yaml")
    assert not is_permitted_config_location(fake_root / "logs"
                                            / "nested.yaml")
    assert ui_state.active_config_path() == (fake_root / "config.yaml")


def test_location_policy_is_the_single_authority_for_discovery_and_open(
        fake_root):
    """Discovery and open share ONE authoritative location check:
    exactly the top-level root files and the examples/ subtree."""
    assert is_permitted_config_location(fake_root / "config.yaml")
    assert is_permitted_config_location(fake_root / "examples" / "demo"
                                        / "demo.yaml")
    assert not is_permitted_config_location(fake_root / "docs" / "note.yaml")
    assert not is_permitted_config_location(fake_root / "tests"
                                            / "fixtures.yaml")
    assert not is_permitted_config_location(fake_root / "logs"
                                            / "nested.yaml")
    # Discovery never offers a non-permitted location, and every offered
    # path passes the same check the open workflow enforces.
    for path in discover_yaml_configs():
        assert is_permitted_config_location(path)
    names = [project_settings.config_display_label(path)
             for path in discover_yaml_configs()]
    assert not any(name.startswith("docs/") or name.startswith("tests/")
                   or name.startswith("logs/") for name in names)


# --------------------------------------------------------------------------- #
# Stage 2 follow-up (C2): discovery never traverses symlink directories
# --------------------------------------------------------------------------- #

def test_discovery_does_not_traverse_an_examples_symlink_pointing_outside(
        fake_root, tmp_path):
    """A symlinked directory inside examples/ pointing OUTSIDE the project
    is never traversed: its configurations are not offered and cannot be
    opened through the symlink path."""
    (tmp_path / "outside_dir").mkdir()
    (tmp_path / "outside_dir" / "real.yaml").write_text(
        _valid_config_text(fake_root / "data" / "in.csv"), encoding="utf-8")
    escape_dir = fake_root / "examples" / "demo" / "escape_dir"
    escape_dir.symlink_to(tmp_path / "outside_dir", target_is_directory=True)

    names = [project_settings.config_display_label(path)
             for path in discover_yaml_configs()]
    assert not any("escape_dir" in name for name in names)
    assert str((tmp_path / "outside_dir" / "real.yaml").resolve()) \
        not in {str(path) for path in discover_yaml_configs()}
    with pytest.raises(ConfigSelectionError):
        open_config(escape_dir / "real.yaml")


def test_discovery_survives_symlink_loops_and_ancestor_links(fake_root):
    """Symlink loops and links back to ancestors are never followed:
    discovery terminates, offers no symlinked directory entries and no
    duplicates of the real configurations behind them."""
    loop = fake_root / "examples" / "demo" / "loop"
    loop.symlink_to(fake_root / "examples" / "demo",
                    target_is_directory=True)          # points at itself
    up = fake_root / "examples" / "demo" / "up"
    up.symlink_to(fake_root / "examples",
                  target_is_directory=True)            # points at ancestor

    configs = discover_yaml_configs()                  # MUST terminate
    names = [project_settings.config_display_label(path)
             for path in configs]
    assert names.count("examples/demo/demo.yaml") == 1
    assert not any("loop" in name for name in names)
    assert not any("/up/" in name for name in names)


def test_discovery_and_open_reject_a_symlinked_examples_directory(
        fake_root, tmp_path):
    """When examples/ ITSELF resolves outside the project root, NOTHING
    under it is permitted: it is not scanned and cannot be opened."""
    (tmp_path / "outside_examples").mkdir()
    (tmp_path / "outside_examples" / "real.yaml").write_text(
        _valid_config_text(fake_root / "data" / "in.csv"), encoding="utf-8")
    shutil.rmtree(fake_root / "examples")
    (fake_root / "examples").symlink_to(tmp_path / "outside_examples",
                                        target_is_directory=True)

    configs = discover_yaml_configs()
    names = [project_settings.config_display_label(path)
             for path in configs]
    assert names == ["config.yaml"]
    assert not is_permitted_config_path(tmp_path / "outside_examples"
                                        / "real.yaml")
    with pytest.raises(ConfigSelectionError):
        open_config(fake_root / "examples" / "real.yaml")


def test_nested_example_configurations_remain_discoverable_and_openable(
        fake_root):
    """Ordinary YAML configurations in nested examples subdirectories keep
    working (C2 must not break the legitimate examples/ recursion)."""
    deep_dir = fake_root / "examples" / "demo" / "nested" / "deep"
    deep_dir.mkdir(parents=True)
    (deep_dir / "deep.yaml").write_text(
        _valid_config_text(fake_root / "data" / "in.csv"), encoding="utf-8")

    names = [project_settings.config_display_label(path)
             for path in discover_yaml_configs()]
    assert "examples/demo/nested/deep/deep.yaml" in names

    opened = open_config(fake_root / "examples" / "demo" / "nested" / "deep"
                         / "deep.yaml")
    assert opened == (deep_dir / "deep.yaml").resolve()
    assert ui_state.active_config_path() == opened
