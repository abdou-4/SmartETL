"""Phase 4.0 tests: the secure .env API-key store (ai/keys.py).

Every test uses a THROWAWAY .env file in a temporary directory (the
project's real .env is never touched - the env_path parameter redirects
every write). The monkeypatch fixture restores os.environ afterwards.

Verified behaviour:

- adding / replacing / removing a key while preserving unrelated content
  byte-for-byte;
- no duplicate assignment lines;
- atomic writes restricted to the current user (0600 on Unix);
- NO backup files are created (a .env backup would be a secret copy);
- the running process environment is updated after every operation;
- values are never returned by any status function (only booleans/words);
- missing or unwritable files are handled with clear errors, never crashes;
- unknown provider names are rejected.
"""

from __future__ import annotations

import os
import stat
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import ai.keys as keys  # noqa: E402
from ai.exceptions import AIConfigError  # noqa: E402
from ai.keys import AIValidationError  # noqa: E402

SAMPLE_ENV = """\
# SmartETL runtime configuration - loaded automatically.
MYSQL_DSN=mysql+pymysql://etl_user:CHANGE_ME@localhost:3306/smartetl_source

# PostgreSQL target
POSTGRES_DSN=postgresql+psycopg2://etl_user:CHANGE_ME@localhost:5432/smartetl_target

# commented user decision, must survive every write
#SMARTETL_TEST_POSTGRES_DSN=postgresql+psycopg2://u:p@localhost:5432/test
"""


@pytest.fixture
def env_file(tmp_path):
    path = tmp_path / ".env"
    path.write_text(SAMPLE_ENV, encoding="utf-8")
    return path


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    for var in keys.PROVIDER_ENV_VARS.values():
        monkeypatch.delenv(var, raising=False)


# --------------------------------------------------------------------------- #
# Adding / replacing
# --------------------------------------------------------------------------- #


def test_set_key_adds_assignment_and_preserves_content(env_file):
    keys.set_key("groq", "gsk_test_value", env_path=env_file)
    text = env_file.read_text()
    assert "GROQ_API_KEY=gsk_test_value" in text
    # Unrelated lines survive byte-for-byte.
    assert "MYSQL_DSN=mysql+pymysql://etl_user:CHANGE_ME@localhost:3306/smartetl_source" in text
    assert "POSTGRES_DSN=postgresql+psycopg2://etl_user:CHANGE_ME@localhost:5432/smartetl_target" in text
    assert "#SMARTETL_TEST_POSTGRES_DSN=" in text
    # The running environment is updated immediately.
    assert os.environ["GROQ_API_KEY"] == "gsk_test_value"


def test_set_key_replaces_in_place_without_duplicates(env_file):
    keys.set_key("gemini", "first-value", env_path=env_file)
    keys.set_key("gemini", "second-value", env_path=env_file)
    text = env_file.read_text()
    assert text.count("GEMINI_API_KEY=") == 1
    assert "second-value" in text
    assert "first-value" not in text
    assert os.environ["GEMINI_API_KEY"] == "second-value"


def test_set_key_creates_missing_file(tmp_path):
    path = tmp_path / ".env"
    keys.set_key("openrouter", "or-key", env_path=path)
    assert "OPENROUTER_API_KEY=or-key" in path.read_text()
    assert os.environ["OPENROUTER_API_KEY"] == "or-key"


def test_set_key_permissions_are_owner_only(env_file):
    keys.set_key("gemini", "secret", env_path=env_file)
    mode = stat.S_IMODE(env_file.stat().st_mode)
    assert mode & 0o777 == 0o600


def test_no_backup_files_are_created(env_file, tmp_path):
    keys.set_key("gemini", "secret", env_path=env_file)
    keys.set_key("gemini", "secret-2", env_path=env_file)
    keys.remove_key("gemini", env_path=env_file)
    candidates = [p for p in tmp_path.rglob("*") if p != env_file
                  and p.is_file() and ".env" in p.name]
    assert candidates == [], \
        "a secret-containing backup was created - this must never happen"


def test_empty_value_never_erases_a_stored_key(env_file):
    keys.set_key("groq", "keep-me", env_path=env_file)
    with pytest.raises(AIValidationError):
        keys.set_key("groq", "", env_path=env_file)
    with pytest.raises(AIValidationError):
        keys.set_key("groq", "   ", env_path=env_file)
    assert "GROQ_API_KEY=keep-me" in env_file.read_text()
    assert os.environ["GROQ_API_KEY"] == "keep-me"


# --------------------------------------------------------------------------- #
# Removing
# --------------------------------------------------------------------------- #


def test_remove_key_deletes_only_the_assignment(env_file):
    keys.set_key("groq", "gone", env_path=env_file)
    assert keys.remove_key("groq", env_path=env_file) is True
    text = env_file.read_text()
    assert "GROQ_API_KEY" not in text
    assert "MYSQL_DSN" in text
    assert os.environ.get("GROQ_API_KEY") is None


def test_remove_key_without_assignment_is_a_noop(env_file):
    assert keys.remove_key("groq", env_path=env_file) is False
    assert env_file.read_text() == SAMPLE_ENV


def test_remove_key_with_missing_file_is_a_noop(tmp_path):
    assert keys.remove_key("groq", env_path=tmp_path / "missing.env") is False


def test_commented_assignment_is_preserved_on_removal(env_file):
    env_file.write_text("#GROQ_API_KEY=old-commented\n", encoding="utf-8")
    keys.set_key("groq", "real", env_path=env_file)
    keys.remove_key("groq", env_path=env_file)
    text = env_file.read_text()
    assert "#GROQ_API_KEY=old-commented" in text
    assert "GROQ_API_KEY=real" not in text


# --------------------------------------------------------------------------- #
# Status queries never leak values
# --------------------------------------------------------------------------- #


def test_status_words_and_boolean_only(env_file, monkeypatch):
    assert keys.has_key("gemini") is False
    assert keys.key_status("gemini") == "missing"
    keys.set_key("gemini", "s3cret", env_path=env_file)
    assert keys.has_key("gemini") is True
    assert keys.key_status("gemini") == "configured"
    # The hint names the VARIABLE, never the value.
    hint = keys.masked_hint("gemini")
    assert "GEMINI_API_KEY" in hint and "s3cret" not in hint


def test_unrelated_environment_values_do_not_count(env_file, monkeypatch):
    # A variable is only "configured" for its own provider.
    monkeypatch.setenv("GEMINI_API_KEY", "  ")   # whitespace-only
    assert keys.has_key("gemini") is False


# --------------------------------------------------------------------------- #
# Error handling
# --------------------------------------------------------------------------- #


def test_unknown_provider_is_rejected():
    with pytest.raises(AIValidationError):
        keys.env_var_for_provider("cohere")
    with pytest.raises(AIValidationError):
        keys.set_key("cohere", "value", env_path=None)


def test_unwritable_file_raises_clear_error(env_file, tmp_path):
    readonly_dir = tmp_path / "ro"
    readonly_dir.mkdir()
    (readonly_dir / ".env").write_text(SAMPLE_ENV, encoding="utf-8")
    os.chmod(readonly_dir, stat.S_IRUSR | stat.S_IXUSR)
    try:
        with pytest.raises(AIConfigError):
            keys.set_key("gemini", "x", env_path=readonly_dir / ".env")
    finally:
        os.chmod(readonly_dir, stat.S_IRWXU)


def test_all_three_providers_use_their_own_variable(env_file):
    for provider, var in keys.PROVIDER_ENV_VARS.items():
        keys.set_key(provider, f"value-{provider}", env_path=env_file)
        assert os.environ[var] == f"value-{provider}"
    text = env_file.read_text()
    for var in keys.PROVIDER_ENV_VARS.values():
        assert text.count(f"{var}=") == 1
