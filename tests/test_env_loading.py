"""Tests for the automatic ``.env`` management (``smartetl_env.py``).

The tests use temporary project roots and unique variable names, so they
never depend on (or leak) the developer's real credentials - and, importantly,
they never write to the real project-root ``.env`` file (earlier revisions of
this suite accidentally overwrote it while simulating a project root).
Verified behaviours:

1. the variables are read from the project-root ``.env`` file - never from
   the terminal's current working directory;
2. a variable that was already exported in the environment is NOT overwritten
   (``override=False``);
3. a missing ``.env`` is created automatically with placeholder credentials,
   and a managed variable that an existing file does not mention at all is
   appended - user lines (including commented-out ones) are never touched;
4. ``app.py``, ``etl.py`` and ``tests/conftest.py`` all wire the loader in
   before anything reads the DSNs.
"""

from __future__ import annotations

import ast
import importlib.util
import os
import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402  (import after the sys.path tweak above)
import smartetl_env  # noqa: E402
from smartetl_env import ensure_project_env, load_project_env  # noqa: E402
from smartetl_env import project_env_path  # noqa: E402

# Unique names so the tests cannot collide with real configuration variables.
FILE_VAR = "SMARTETL_TEST_DOTENV_ONLY_VAR"
EXPORT_VAR = "SMARTETL_TEST_EXPORTED_VAR"
DSN_VAR = "SMARTETL_TEST_DOTENV_DSN"


def _assignments(content: str, name: str) -> list[str]:
    """Every uncommented ``name=...`` line of a dotenv file."""
    return [line for line in content.splitlines()
            if line.startswith(f"{name}=")]


@pytest.fixture(autouse=True)
def _clean_test_variables(monkeypatch):
    """Make sure the unique test variables never survive a test."""
    monkeypatch.delenv(FILE_VAR, raising=False)
    monkeypatch.delenv(EXPORT_VAR, raising=False)
    monkeypatch.delenv(DSN_VAR, raising=False)
    yield
    os.environ.pop(FILE_VAR, None)
    os.environ.pop(EXPORT_VAR, None)
    os.environ.pop(DSN_VAR, None)


def _write_env(directory: Path, content: str) -> Path:
    env_file = directory / ".env"
    env_file.write_text(content, encoding="utf-8")
    return env_file


# --------------------------------------------------------------------------- #
# Loading from the correct file
# --------------------------------------------------------------------------- #


def test_loads_variables_from_explicit_env_file(tmp_path):
    _write_env(tmp_path, f"{FILE_VAR}=from_file\n")
    assert load_project_env(tmp_path / ".env") is True
    assert os.environ[FILE_VAR] == "from_file"


def test_project_env_path_is_resolved_from_module_location(tmp_path, monkeypatch):
    """The default path is <project root>/.env, independent of the cwd."""
    monkeypatch.chdir(tmp_path)  # simulate starting streamlit from elsewhere
    expected = Path(smartetl_env.__file__).resolve().parent / ".env"
    assert project_env_path() == expected


def test_default_load_reads_project_root_env_not_cwd(tmp_path, monkeypatch):
    """A .env in the current directory is ignored by the default loader.

    Both directories are temporary: the real project-root ``.env`` is never
    read or written here.
    """
    (tmp_path / ".env").write_text(f"{FILE_VAR}=from_cwd\n", encoding="utf-8")
    project_root = tmp_path / "project"
    project_root.mkdir()
    (project_root / ".env").write_text(f"{FILE_VAR}=from_project_root\n",
                                       encoding="utf-8")
    monkeypatch.setattr(smartetl_env, "PROJECT_ROOT", project_root)
    monkeypatch.chdir(tmp_path)  # a .env in the cwd must be ignored

    assert load_project_env() is True
    assert os.environ[FILE_VAR] == "from_project_root"


def test_missing_env_file_is_not_an_error(tmp_path):
    assert load_project_env(tmp_path / "does_not_exist.env") is False


# --------------------------------------------------------------------------- #
# Precedence: exported variables win
# --------------------------------------------------------------------------- #


def test_exported_variable_is_never_overwritten(tmp_path):
    _write_env(tmp_path, f"{EXPORT_VAR}=from_file\n")
    os.environ[EXPORT_VAR] = "exported"  # explicitly exported by the user
    assert load_project_env(tmp_path / ".env") is True
    assert os.environ[EXPORT_VAR] == "exported"


def test_loader_never_prints_variable_values(tmp_path, capsys):
    secret = "super_secret_value_42"
    _write_env(tmp_path, f"{FILE_VAR}={secret}\n")
    load_project_env(tmp_path / ".env")
    captured = capsys.readouterr()
    assert secret not in captured.out
    assert secret not in captured.err


# --------------------------------------------------------------------------- #
# ensure_project_env: create on first use, complete, never overwrite
# --------------------------------------------------------------------------- #


def test_ensure_creates_env_file_with_managed_template(tmp_path, monkeypatch):
    """No .env yet: one is created with placeholder credentials."""
    monkeypatch.setattr(smartetl_env, "PROJECT_ROOT", tmp_path)

    created = ensure_project_env()

    assert created == tmp_path / ".env"
    content = (tmp_path / ".env").read_text(encoding="utf-8")
    assert len(_assignments(content, "MYSQL_DSN")) == 1
    assert len(_assignments(content, "POSTGRES_DSN")) == 1
    assert len(_assignments(content, "MONGODB_URI")) == 1
    assert "MONGODB_URI=mongodb://localhost:27017" in content
    assert "CHANGE_ME" in content
    # The destructive PostgreSQL integration tests stay opt-in: their DSN
    # ships commented out and must never activate by itself.
    assert "#SMARTETL_TEST_POSTGRES_DSN=" in content
    assert _assignments(content, "SMARTETL_TEST_POSTGRES_DSN") == []


def test_ensure_never_overwrites_existing_variables(tmp_path, monkeypatch):
    """An existing .env keeps its lines; only missing blocks are appended."""
    monkeypatch.setattr(smartetl_env, "PROJECT_ROOT", tmp_path)
    real_dsn = "mysql+pymysql://real_user:real_password@db.example.com:3306/prod"
    (tmp_path / ".env").write_text(
        f"MYSQL_DSN={real_dsn}\n"
        f"{DSN_VAR}=postgresql+psycopg2://u:p@localhost:5432/db\n",
        encoding="utf-8")

    ensure_project_env()

    content = (tmp_path / ".env").read_text(encoding="utf-8")
    assert real_dsn in content                      # untouched user line
    assert len(_assignments(content, "MYSQL_DSN")) == 1   # no duplicate block
    assert f"{DSN_VAR}=postgresql+psycopg2://u:p@localhost:5432/db" in content
    assert len(_assignments(content, "POSTGRES_DSN")) == 1  # appended
    assert len(_assignments(content, "MONGODB_URI")) == 1  # appended
    assert "#SMARTETL_TEST_POSTGRES_DSN=" in content



def test_ensure_never_overwrites_existing_mongodb_uri(tmp_path, monkeypatch):
    monkeypatch.setattr(smartetl_env, "PROJECT_ROOT", tmp_path)
    configured_uri = "mongodb+srv://reader:private@example.test/app"
    (tmp_path / ".env").write_text(
        f"MONGODB_URI={configured_uri}\n", encoding="utf-8")

    ensure_project_env()

    content = (tmp_path / ".env").read_text(encoding="utf-8")
    assert _assignments(content, "MONGODB_URI") == [
        f"MONGODB_URI={configured_uri}"]
    assert "MONGODB_URI=mongodb://localhost:27017" not in content

def test_ensure_respects_commented_out_variables(tmp_path, monkeypatch):
    """A commented-out managed line counts as a deliberate user decision."""
    monkeypatch.setattr(smartetl_env, "PROJECT_ROOT", tmp_path)
    (tmp_path / ".env").write_text("# MYSQL_DSN=deliberately_disabled\n",
                                   encoding="utf-8")

    ensure_project_env()

    content = (tmp_path / ".env").read_text(encoding="utf-8")
    assert "# MYSQL_DSN=deliberately_disabled" in content
    assert _assignments(content, "MYSQL_DSN") == []  # not force-enabled


def test_ensure_is_idempotent(tmp_path, monkeypatch):
    monkeypatch.setattr(smartetl_env, "PROJECT_ROOT", tmp_path)
    ensure_project_env()
    first = (tmp_path / ".env").read_text(encoding="utf-8")
    ensure_project_env()
    assert (tmp_path / ".env").read_text(encoding="utf-8") == first


def test_ensure_never_prints_variable_values(tmp_path, monkeypatch, capsys):
    secret = "super_secret_existing_value"
    monkeypatch.setattr(smartetl_env, "PROJECT_ROOT", tmp_path)
    (tmp_path / ".env").write_text(f"MYSQL_DSN={secret}\n", encoding="utf-8")

    ensure_project_env()

    captured = capsys.readouterr()
    assert secret not in captured.out
    assert secret not in captured.err


@pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0,
                    reason="root ignores directory permissions")
def test_ensure_survives_an_unwritable_project_root(tmp_path, monkeypatch):
    """A read-only project root must not crash the entry points."""
    readonly = tmp_path / "readonly"
    readonly.mkdir()
    readonly.chmod(0o500)
    monkeypatch.setattr(smartetl_env, "PROJECT_ROOT", readonly)
    try:
        assert ensure_project_env() is None
    finally:
        readonly.chmod(0o700)


# --------------------------------------------------------------------------- #
# Entry-point wiring
# --------------------------------------------------------------------------- #


def test_app_loads_env_before_importing_etl():
    """app.py creates and loads the .env before `import etl` is executed."""
    source = (Path(etl.__file__).resolve().parent / "app.py").read_text(
        encoding="utf-8")
    tree = ast.parse(source)

    etl_import_index = None
    call_names: list[str] = []
    for position, node in enumerate(tree.body):
        if isinstance(node, ast.Import):
            if any(alias.name == "etl" for alias in node.names):
                etl_import_index = position
        if (isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)
                and isinstance(node.value.func, ast.Name)):
            call_names.append(node.value.func.id)

    assert etl_import_index is not None, "app.py must import etl"
    assert "ensure_project_env" in call_names, \
        "app.py must call ensure_project_env()"
    assert "load_project_env" in call_names, \
        "app.py must call load_project_env()"
    assert call_names.index("ensure_project_env") < \
        call_names.index("load_project_env"), \
        "the .env must be created before it is loaded"
    assert call_names.index("load_project_env") < etl_import_index, (
        "load_project_env() must run before `import etl`, i.e. before any "
        "module that reads MYSQL_DSN / POSTGRES_DSN")


def test_cli_main_creates_and_loads_project_env(monkeypatch, tmp_path):
    """etl.main() creates the .env if needed, then loads it, before the ${...}
    placeholders of the YAML configuration are expanded."""
    calls: list[str] = []
    monkeypatch.setattr(etl, "ensure_project_env",
                        lambda *a, **kw: calls.append("ensure"))
    monkeypatch.setattr(etl, "load_project_env",
                        lambda *a, **kw: calls.append("load") or True)

    config_file = tmp_path / "config.yaml"
    config_file.write_text(
        "pipeline:\n"
        "  name: env_check\n"
        "  sources:\n"
        "    - name: csv_source\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n"
        "    mode: append\n",
        encoding="utf-8")

    exit_code = etl.main(["validate-config", "--config", str(config_file)])

    assert exit_code == 0
    assert calls == ["ensure", "load"], \
        "etl.main() must create then load the project .env"


def test_cli_validate_config_works_with_dotenv_only(tmp_path, monkeypatch):
    """End to end: a ${VAR} placeholder is resolved through the .env file.

    A dedicated configuration whose DSN placeholder only exists in a
    temporary project-root .env is validated without exporting anything.
    The loader is pointed at a temporary project root, so the developer's
    real ``.env`` is never read, written or wiped by this test.
    """
    config_content = (
        "pipeline:\n"
        "  name: env_check\n"
        "  sources:\n"
        "    - name: csv_source\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: \"${SMARTETL_TEST_DOTENV_DSN}\"\n"
        "    table: t\n"
        "    mode: append\n"
    )
    config_file = tmp_path / "config.yaml"
    config_file.write_text(config_content, encoding="utf-8")

    project_root = tmp_path / "project"
    project_root.mkdir()
    (project_root / ".env").write_text(
        f"{DSN_VAR}=postgresql+psycopg2://u:p@localhost:5432/db\n",
        encoding="utf-8")
    monkeypatch.setattr(smartetl_env, "PROJECT_ROOT", project_root)
    monkeypatch.delenv(DSN_VAR, raising=False)

    assert etl.main(["validate-config", "--config", str(config_file)]) == 0
    assert os.environ[DSN_VAR] == "postgresql+psycopg2://u:p@localhost:5432/db"


def test_pytest_conftest_creates_and_loads_the_project_env(monkeypatch):
    """tests/conftest.py runs ensure_project_env() then load_project_env()."""
    calls: list[str] = []
    monkeypatch.setattr(smartetl_env, "ensure_project_env",
                        lambda: calls.append("ensure"))
    monkeypatch.setattr(smartetl_env, "load_project_env",
                        lambda *a, **kw: calls.append("load") or True)

    conftest_path = Path(__file__).resolve().parents[1] / "tests" / "conftest.py"
    spec = importlib.util.spec_from_file_location("smartetl_conftest_probe",
                                                  conftest_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert calls == ["ensure", "load"], \
        "the pytest session must create (if needed) then load the project .env"


# --------------------------------------------------------------------------- #
# The Data Sources page must actually use the loaded variables
# --------------------------------------------------------------------------- #


def test_mysql_source_dsn_expands_raw_placeholder(monkeypatch):
    """The view stores the raw ${...} placeholder; it must be expanded.

    Regression: the Data Sources page showed 'MYSQL_DSN is not set' even when
    the variable was available, because the helper read the wrong view key.
    """
    import app  # noqa: F401  (imported after the sys.path tweak above)

    source = {"name": "clients_mysql", "type": "mysql",
              "raw_dsn": "${SMARTETL_TEST_DOTENV_DSN}"}
    monkeypatch.setenv("SMARTETL_TEST_DOTENV_DSN",
                       "mysql+pymysql://user:pw@localhost:3306/dbname")
    assert app.mysql_source_dsn(source) == \
        "mysql+pymysql://user:pw@localhost:3306/dbname"

    monkeypatch.delenv("SMARTETL_TEST_DOTENV_DSN")
    assert app.mysql_source_dsn(source) is None


def test_data_sources_page_recognizes_mysql_dsn_from_dotenv(tmp_path, monkeypatch):
    """The exact user scenario: credentials only in the project-root ``.env``.

    The Data Sources page must then show the configured database (parsed from
    the DSN, never the credentials) instead of the 'is not set' warning.
    The loader is pointed at a temporary project root, so the developer's real
    ``.env`` file is never read or modified by this test.
    """
    from streamlit.testing.v1 import AppTest

    previous_dsn = os.environ.get("MYSQL_DSN")
    monkeypatch.delenv("MYSQL_DSN", raising=False)  # nothing exported here
    monkeypatch.setattr(smartetl_env, "PROJECT_ROOT", tmp_path)
    (tmp_path / ".env").write_text(
        "MYSQL_DSN=mysql+pymysql://user:pw@localhost:3306/dbname_check\n",
        encoding="utf-8")
    assert load_project_env() is True
    assert os.environ["MYSQL_DSN"] == \
        "mysql+pymysql://user:pw@localhost:3306/dbname_check"

    def page_under_test():
        import app  # noqa: F401  (AppTest.from_function has no module globals)
        app.render_connections_page()

    at = AppTest.from_function(page_under_test, default_timeout=120)
    at.run()
    assert not at.exception

    def flatten(block):
        children = getattr(block, "children", None)
        items = (list(children.values()) if hasattr(children, "values")
                 else (children or []))
        for child in items:
            if hasattr(child, "children"):
                yield from flatten(child)
            else:
                yield child

    body = " ".join(str(getattr(el, "value", getattr(el, "body", "")))
                    for el in flatten(at.main))
    assert "MYSQL_DSN is not set" not in body
    assert "dbname_check" in body   # configured database, parsed from the DSN
    assert "pw@" not in body        # credentials are never displayed

    # Restore the environment exactly as the test found it.
    if previous_dsn is None:
        os.environ.pop("MYSQL_DSN", None)
    else:
        os.environ["MYSQL_DSN"] = previous_dsn
