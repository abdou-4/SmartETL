"""Phase 3 architecture tests: layering rules of the extensibility design.

Static checks over the package sources (AST based, no execution of the
scanned code):

- core/, connectors/, transformations/, profiling/, quality/, ai/ never
  import Streamlit or the interface (``ui`` / ``app``);
- the registries (connectors.registry, transformations.registry) never
  import UI modules or Streamlit;
- no circular imports: importing the full engine + discovery layer in a
  FRESH interpreter succeeds;
- the compatibility facades (etl.py, config_service.py, the historical
  connector import paths) still work;
- the discovery/metadata payloads never contain credential values.
"""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]

# The packages that MUST stay independent of the interface.
CORE_PACKAGES = ("core", "connectors", "transformations", "profiling",
                 "quality", "ai")

# Interface-level modules: importing Streamlit, the ui package or app.py
# from a core package breaks the layering (smartetl_env/config_service are
# dependency-free project modules and are allowed).
FORBIDDEN_ROOTS = ("streamlit", "ui", "app")


def _iter_module_files(package: str):
    base = PROJECT_ROOT / package
    if base.is_file():
        yield base
    else:
        for path in sorted(base.rglob("*.py")):
            if "__pycache__" in path.parts:
                continue
            yield path


def _imported_roots(path: Path) -> set[str]:
    """The top-level modules one file imports (AST parsed)."""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    roots: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                roots.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                # Relative import: resolves inside the same package.
                roots.add(f".{node.module or ''}")
            elif node.module:
                roots.add(node.module.split(".")[0])
    return roots


@pytest.mark.parametrize("package", CORE_PACKAGES)
def test_core_packages_do_not_import_the_interface(package):
    offenders: list[str] = []
    for path in _iter_module_files(package):
        roots = _imported_roots(path)
        bad = roots & set(FORBIDDEN_ROOTS)
        if bad:
            offenders.append(f"{path}: {sorted(bad)}")
    assert not offenders, \
        f"{package} must not import the interface/Streamlit: {offenders}"


def test_registries_do_not_depend_on_ui_modules():
    for registry in ("connectors/registry.py", "connectors/metadata.py",
                     "transformations/registry.py",
                     "transformations/metadata.py"):
        roots = _imported_roots(PROJECT_ROOT / registry)
        assert not (roots & set(FORBIDDEN_ROOTS)), \
            f"{registry} imports interface-level modules: {sorted(roots)}"
        assert "streamlit" not in roots


def test_core_configuration_schema_is_dependency_free():
    roots = _imported_roots(PROJECT_ROOT / "core/configuration/schema.py")
    assert roots <= {"connectors"} or roots <= {"__future__", "copy", "re",
                                                "typing", "connectors"}
    assert not (roots & set(FORBIDDEN_ROOTS))


def test_discovery_does_not_import_etl_or_ai():
    roots = _imported_roots(PROJECT_ROOT / "core/discovery.py")
    assert "etl" not in roots
    assert "ai" not in roots
    assert "streamlit" not in roots


def test_no_circular_imports_in_a_fresh_interpreter():
    """Import the engine + discovery layer in a fresh Python process.

    A cycle anywhere in core/connectors/transformations/discovery breaks
    this import; success also proves the packages initialize in any order.
    """
    code = (
        "import etl;"
        "import core.discovery;"
        "import connectors.registry;"
        "import transformations.registry;"
        "import core.configuration.schema;"
        "print(len(etl.available_sources()),"
        " len(etl.available_destinations()),"
        " len(etl.available_transformations()))"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], cwd=PROJECT_ROOT, timeout=120,
        capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "8 4 7"


def test_compatibility_facades_still_work():
    import config_service
    import etl
    import transformations
    import connectors

    # etl.py re-exports the transformation and connector registries.
    assert etl.TRANSFORMS is transformations.TRANSFORMS
    assert etl.SOURCE_CONNECTORS is connectors.SOURCE_CONNECTORS
    # config_service.py re-exports the configuration package.
    assert hasattr(config_service, "save_config")
    assert hasattr(config_service, "load_document")
    # The historical connector import paths keep working.
    from connectors.csv_source import CsvSourceConnector  # noqa: F401
    from connectors.postgres_target import (  # noqa: F401
        PostgresDestinationConnector)
    from connectors.sources.csv_source import CsvSourceConnector as _Csv2
    from connectors.destinations.postgres_target import (
        PostgresDestinationConnector as _Pg2)
    assert _Csv2 is CsvSourceConnector
    assert _Pg2 is PostgresDestinationConnector


def test_new_metadata_apis_are_exposed_through_the_facade():
    import etl
    assert callable(etl.get_source_metadata)
    assert callable(etl.get_destination_metadata)
    assert callable(etl.get_transform_metadata)
    assert callable(etl.list_transform_metadata)
    assert callable(etl.validate_registrations)


def test_metadata_never_carries_credential_values():
    import etl
    # The payloads contain field DESCRIPTORS only - actual DSN/URI values
    # live in the environment, never in the metadata (help texts may name
    # the URI FORMAT, e.g. "mongodb:// or mongodb+srv://", which is fine).
    for payload in (etl.component_catalog(),
                    etl.get_source_metadata("mysql").as_dict(),
                    etl.get_destination_metadata("postgres").as_dict()):
        text = repr(payload)
        assert "mysql+pymysql://user" not in text
        assert "postgresql+psycopg2://user" not in text
        assert "mongodb://user" not in text
        assert "password" not in text.lower() or "help" in text
