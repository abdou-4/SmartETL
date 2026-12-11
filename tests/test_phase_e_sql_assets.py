"""Phase E tests: the university_dw SQL package against a real PostgreSQL.

These tests exercise examples/university_dw/sql/ END TO END (schema DDL,
staging, dimension upserts, surrogate-key resolution, fact inserts,
quarantine, validation) on a REAL disposable PostgreSQL server.

They are SKIPPED unless SMARTETL_TEST_POSTGRES_DSN is set, e.g.:

    export SMARTETL_TEST_POSTGRES_DSN="postgresql+psycopg2://user:pw@localhost:5432/smartetl_test"

The DSN must point to a DEDICATED test database: the fixture drops the
'staging' and 'dw' schemas of that database before every session. The
user's real dw_universite database is never touched by the test suite.

Source coverage of this integration test:

- the CSV flows (Mathematiques students/notes/modules/teachers, absences)
  and the Excel flows (Economie, all four sheets) run through the REAL
  SmartETL engine (etl.run, flow selection, refresh loads);
- the MySQL and MongoDB flows cannot run here (no live servers): their TP
  sample rows are staged through the SAME load path the engine uses
  (connectors extraction helpers for fidelity + load_postgres_refresh),
  which is clearly marked in the helpers below;
- the optional 99 SQL seed (Genie civil nested modules) is applied, so the
  full TP sample dataset resolves without quarantined rows.

Static SQL checks are NOT possible for PostgreSQL-specific syntax (DO
blocks, ON CONFLICT arbiter semantics); without the DSN these integration
tests are skipped and marked as NOT RUN.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from connectors.base import apply_string_columns  # noqa: E402
from connectors.mongodb_source import documents_to_frame  # noqa: E402

psycopg2 = pytest.importorskip("psycopg2", reason="psycopg2 not installed")

PROJECT_ROOT = Path(__file__).resolve().parents[1]
EXAMPLE_DIR = PROJECT_ROOT / "examples" / "university_dw"
CONFIG_PATH = EXAMPLE_DIR / "university_dw.yaml"
SQL_DIR = EXAMPLE_DIR / "sql"

TEST_DSN = os.environ.get("SMARTETL_TEST_POSTGRES_DSN", "")
PSYCOPG2_DSN = TEST_DSN.replace("postgresql+psycopg2://", "postgresql://")

pytestmark = pytest.mark.skipif(
    not TEST_DSN,
    reason="SMARTETL_TEST_POSTGRES_DSN is not set - the SQL package "
           "integration tests are SKIPPED and NOT RUN (see the example "
           "README, section 9)",
)


# --------------------------------------------------------------------------- #
# Helpers (clearly marked simulation of the MySQL/MongoDB source systems)
# --------------------------------------------------------------------------- #


def _run_script(cursor, script_name: str) -> list[str]:
    """Execute one SQL script of the package, return its NOTICE lines."""
    notices_before = len(cursor.connection.notices)
    with (SQL_DIR / script_name).open("r", encoding="utf-8") as handle:
        cursor.execute(handle.read())
    notices = cursor.connection.notices[notices_before:]
    del cursor.connection.notices[notices_before:]
    return [str(notice) for notice in notices]


def _query_scalar(cursor, sql: str, parameters=None):
    if parameters is None:
        cursor.execute(sql)
    else:
        cursor.execute(sql, parameters)
    return cursor.fetchone()[0]


def _stage_mysql_like_frame(cursor, frame: pd.DataFrame, table: str) -> None:
    """Stage rows exactly like the MySQL flows would (same load path).

    SIMULATION: no live MySQL server is available in the test environment.
    The frame is built with the Phase A string_columns conversion the
    connector applies, then loaded with the engine's own transactional
    refresh loader into the staging schema.
    """
    etl.load_postgres_refresh(frame, TEST_DSN, table, schema="staging")


def _stage_mongodb_like_frame(cursor, documents: list[dict],
                              drop_columns: list[str], string_columns:
                              list[str], add: dict[str, str],
                              table: str) -> None:
    """Stage rows exactly like the MongoDB flows would (same load path).

    SIMULATION: no live MongoDB server is available; documents_to_frame is
    the connector's own flattening function (projection simulated by
    dropping the excluded fields), and the load uses the engine's refresh
    loader.
    """
    frame = documents_to_frame(documents, string_columns=string_columns,
                               label="phase-e-test")
    frame = frame.drop(columns=[column for column in drop_columns
                                if column in frame.columns])
    for name, value in add.items():
        frame[name] = value
    etl.load_postgres_refresh(frame, TEST_DSN, table, schema="staging")


TP_GC_EVALUATIONS = [
    {"id_evaluation": 301, "matricule": "GC001", "nom": "Bensaid",
     "prenom": "Ilyes", "departement": "Genie civil",
     "code_module": "MEC01", "annee_universitaire": "2024-2025",
     "semestre": "S1", "note": 13.5, "session": "Normale",
     "date_naissance": "2003-03-17"},
    {"id_evaluation": 302, "matricule": "GC002", "nom": "Cherif",
     "prenom": "Aya", "departement": "Genie civil",
     "code_module": "MEC01", "annee_universitaire": "2024-2025",
     "semestre": "S1", "note": 7.5, "session": "Normale",
     "date_naissance": "2002-12-05"},
]

TP_GC_ENSEIGNANTS = [
    {"code_enseignant": "ENSGC01", "nom": "Brahimi", "prenom": "Nabil",
     "grade": "MCA", "departement": "Genie civil",
     "modules": [{"code_module": "MEC01"}]},
    {"code_enseignant": "ENSGC02", "nom": "Tahar", "prenom": "Lamia",
     "grade": "MAA", "departement": "Genie civil",
     "modules": [{"code_module": "MATGC01"}]},
]


# --------------------------------------------------------------------------- #
# Session fixture: fresh schemas, SQL scripts in order, staging data
# --------------------------------------------------------------------------- #


@pytest.fixture(scope="session")
def warehouse():
    """A disposable warehouse: fresh schemas, flows, scripts 02/03 applied.

    Yields a psycopg2 cursor on the test database; the schemas are dropped
    again after the session. The test database MUST be dedicated - this
    fixture destroys 'staging' and 'dw' in it.
    """
    # Placeholder credentials for the whole-config validation of etl.run;
    # the POSTGRES DSN is the real test DSN, the others are never dialed
    # (only the CSV/Excel flows actually run).
    previous = {name: os.environ.get(name)
                for name in ("UNIV_MYSQL_DSN", "UNIV_MONGO_URI",
                             "UNIV_POSTGRES_DSN")}
    os.environ.setdefault("UNIV_MYSQL_DSN",
                          "mysql+pymysql://user:pw@localhost:3306/src_informatique")
    os.environ.setdefault("UNIV_MONGO_URI", "mongodb://localhost:27017")
    os.environ["UNIV_POSTGRES_DSN"] = TEST_DSN

    # The Excel workbook is a generated artifact (see the README): build it
    # from the TP sample rows before the Economie flows run.
    sys.path.insert(0, str(EXAMPLE_DIR / "source_setup"))
    try:
        from make_economie_excel import build_workbook
        build_workbook(EXAMPLE_DIR / "data" / "economie.xlsx")
    finally:
        sys.path.remove(str(EXAMPLE_DIR / "source_setup"))

    connection = psycopg2.connect(PSYCOPG2_DSN)
    connection.autocommit = True
    cursor = connection.cursor()

    try:
        cursor.execute("DROP SCHEMA IF EXISTS staging CASCADE")
        cursor.execute("DROP SCHEMA IF EXISTS dw CASCADE")
        _run_script(cursor, "00_create_dw_schema.sql")
        _run_script(cursor, "01_create_staging.sql")

        # ---- Real flows: CSV + Excel (SmartETL engine, per-flow runs) --- #
        for flow_name in ("students_mathematiques", "notes_mathematiques",
                          "enseignants_mathematiques",
                          "modules_mathematiques",
                          "students_economie", "notes_economie",
                          "enseignants_economie", "modules_economie",
                          "absences"):
            summary = etl.run(CONFIG_PATH, flow=flow_name,
                              confirm_refresh=True)
            assert summary["overall_status"] == "success", (flow_name, summary)

        # ---- Simulated flows: MySQL (no live server, same load path) --- #
        etudiants = pd.DataFrame({
            "matricule": ["INF001", "INF002", "INF003"],
            "nom": ["Benali", "Mansouri", "Kaci"],
            "prenom": ["Amine", "Lina", "Yacine"],
            "date_naissance": ["2003-04-12", "2002-11-03", "2003-07-21"],
            "departement": ["Informatique"] * 3,
        }).pipe(apply_string_columns, ["matricule"], label="t",
              location="the simulated MySQL result")
        etudiants["source_systeme"] = "mysql_informatique"
        _stage_mysql_like_frame(cursor, etudiants, "etudiants_brut_informatique")

        notes = pd.DataFrame({
            "id_note": [1, 2, 3, 4],
            "matricule": ["INF001", "INF001", "INF002", "INF003"],
            "code_module": ["BD01", "ALG01", "BD01", "BD01"],
            "annee_universitaire": ["2024-2025"] * 4,
            "semestre": ["S1"] * 4,
            "note": ["14.50", "11.00", "8.00", "16.00"],
            "session": ["Normale"] * 4,
            "departement": ["Informatique"] * 4,
        }).pipe(apply_string_columns,
                ["id_note", "matricule", "code_module"], label="t",
                location="the simulated MySQL result")
        notes["source_systeme"] = "mysql_informatique"
        _stage_mysql_like_frame(cursor, notes, "notes_brut_informatique")

        enseignants = pd.DataFrame({
            "code_enseignant": ["ENSINF01", "ENSINF02"],
            "nom": ["Bouzid", "Saouli"],
            "prenom": ["Karim", "Nadia"],
            "grade": ["MCA", "MAB"],
            "departement": ["Informatique"] * 2,
        }).pipe(apply_string_columns, ["code_enseignant"], label="t",
              location="the simulated MySQL result")
        enseignants["source_systeme"] = "mysql_informatique"
        _stage_mysql_like_frame(cursor, enseignants, "enseignants_brut_informatique")

        modules = pd.DataFrame({
            "code_module": ["BD01", "ALG01"],
            "libelle_module": ["Bases de données", "Algorithmique"],
            "semestre": ["S1", "S1"],
            "coefficient": ["2", "3"],
            "credits": ["4", "5"],
            "code_enseignant": ["ENSINF01", "ENSINF02"],
            "departement": ["Informatique"] * 2,
        }).pipe(apply_string_columns, ["code_module", "code_enseignant"],
                label="t", location="the simulated MySQL result")
        modules["source_systeme"] = "mysql_informatique"
        _stage_mysql_like_frame(cursor, modules, "modules_brut_informatique")

        # ---- Simulated flows: MongoDB (no live server, same load path) -- #
        _stage_mongodb_like_frame(
            cursor, TP_GC_EVALUATIONS,
            drop_columns=["id_evaluation", "code_module",
                          "annee_universitaire", "semestre", "note",
                          "session"],
            string_columns=["matricule"],
            add={"source_systeme": "mongodb_genie_civil"},
            table="etudiants_brut_geniecivil")

        _stage_mongodb_like_frame(
            cursor, TP_GC_EVALUATIONS,
            drop_columns=["nom", "prenom", "date_naissance"],
            string_columns=["id_evaluation", "matricule", "code_module"],
            add={"source_systeme": "mongodb_genie_civil"},
            table="notes_brut_geniecivil")

        _stage_mongodb_like_frame(
            cursor, TP_GC_ENSEIGNANTS,
            drop_columns=["modules"],
            string_columns=["code_enseignant"],
            add={"source_systeme": "mongodb_genie_civil"},
            table="enseignants_brut_geniecivil")

        # ---- The optional Genie civil module seed (documented step) ----- #
        _run_script(cursor, "99_optional_geniecivil_nested_modules.sql")

        # ---- Dimensions, then facts (TP 4.3 order) ---------------------- #
        _run_script(cursor, "02_populate_dimensions.sql")
        _run_script(cursor, "03_populate_facts.sql")

        yield cursor

    finally:
        connection.close()
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def _problem_counts(cursor) -> dict[str, int]:
    check_cursor = cursor.connection.cursor()
    with (SQL_DIR / "04_validate_warehouse.sql").open("r",
                                                      encoding="utf-8") as fh:
        check_cursor.execute(fh.read())
    rows = check_cursor.fetchall()
    check_cursor.close()
    return {name: value for name, kind, value in rows
            if kind == "problem" and value}


# --------------------------------------------------------------------------- #
# Tests
# --------------------------------------------------------------------------- #


def test_staging_rows_loaded_from_real_flows(warehouse):
    cursor = warehouse
    # 3 math CSV students + 3 eco Excel students + 2 GC MongoDB students
    # (simulated) = 8 rows staged by this session's etudiants loads; the
    # informatique students replace nothing - every flow REFRESHES, so
    # count them separately.
    assert _query_scalar(cursor,
                         "SELECT count(*) FROM staging.v_etudiants_brut") == 11
    assert _query_scalar(
        cursor,
        "SELECT count(*) FROM staging.v_notes_brut") == 13   # 4+4+3+2
    assert _query_scalar(
        cursor,
        "SELECT count(*) FROM staging.absences_brut") == 5


def test_business_keys_staged_as_text_with_leading_zeros(warehouse):
    cursor = warehouse
    cursor.execute(
        "SELECT matricule FROM staging.v_etudiants_brut "
        "WHERE source_systeme = 'csv_mathematiques' ORDER BY matricule",
        )
    assert [row[0] for row in cursor.fetchall()] == ["MAT001", "MAT002",
                                                     "MAT003"]


def test_dimensions_populated_per_tp_sample(warehouse):
    cursor = warehouse
    expected = {"dim_departement": 4, "dim_enseignant": 8,
                "dim_module": 8, "dim_etudiant": 11, "dim_temps": 1,
                "dim_session": 1}
    for table, count in expected.items():
        assert _query_scalar(cursor, f"SELECT count(*) FROM dw.{table}") \
            == count, table


def test_facts_populated_with_resolved_surrogate_keys(warehouse):
    cursor = warehouse
    # 4 informatique + 4 mathematiques + 3 economie + 2 genie civil
    assert _query_scalar(cursor,
                         "SELECT count(*) FROM dw.fact_resultat") == 13
    assert _query_scalar(cursor,
                         "SELECT count(*) FROM dw.fact_absence") == 5
    # The TP pass threshold: valide = note >= 10.
    assert _query_scalar(
        cursor,
        "SELECT count(*) FROM dw.fact_resultat WHERE valide") == 8
    assert _query_scalar(
        cursor,
        "SELECT count(*) FROM dw.fact_resultat WHERE NOT valide") == 5
    # Every fact row carries its source system (traceability, TP 4.1).
    assert _query_scalar(
        cursor,
        "SELECT count(*) FROM dw.fact_resultat "
        "WHERE source_systeme IS NULL") == 0


def test_economie_decimal_comma_resolved_to_12_5(warehouse):
    cursor = warehouse
    cursor.execute(
        "SELECT f.note_obtenue, f.valide FROM dw.fact_resultat f "
        "JOIN dw.dim_etudiant e ON e.etudiant_key = f.etudiant_key "
        "JOIN dw.dim_module m ON m.module_key = f.module_key "
        "WHERE e.matricule = 'ECO001' AND m.code_module = 'ECO01'",
        )
    row = cursor.fetchone()
    assert row is not None
    assert float(row[0]) == 12.50          # the '12,5' TEXT cell
    assert row[1] is True


def test_module_fact_resolves_responsible_teacher(warehouse):
    cursor = warehouse
    cursor.execute(
        "SELECT ens.code_enseignant FROM dw.fact_resultat f "
        "JOIN dw.dim_enseignant ens ON ens.enseignant_key = f.enseignant_key "
        "JOIN dw.dim_module m ON m.module_key = f.module_key "
        "WHERE m.code_module = 'BD01' LIMIT 1")
    row = cursor.fetchone()
    assert row is not None and row[0] == "ENSINF01"


def test_second_full_replay_is_idempotent(warehouse):
    cursor = warehouse
    before = {table: _query_scalar(cursor, f"SELECT count(*) FROM dw.{table}")
              for table in ("dim_departement", "dim_enseignant",
                            "dim_module", "dim_etudiant", "dim_temps",
                            "dim_session", "fact_resultat", "fact_absence")}
    _run_script(cursor, "02_populate_dimensions.sql")
    _run_script(cursor, "03_populate_facts.sql")
    after = {table: _query_scalar(cursor, f"SELECT count(*) FROM dw.{table}")
             for table in before}
    assert after == before
    # The replay notice reports the already-existing rows instead of new
    # inserts (operational count reporting, TP 4.3/4.5).
    notices = " ".join(_run_script(cursor, "03_populate_facts.sql"))
    assert "fact_resultat: 0 row(s) inserted, 13 already existing" in notices
    assert _problem_counts(cursor) == {}


def test_composite_module_key_bd01_in_two_departements(warehouse):
    """BD01 of Informatique and BD01 of Mathematiques are TWO members.

    The synthetic Mathematiques BD01 uses the TP sample teacher/code
    shapes; it is fully removed again so later checks stay clean.
    """
    cursor = warehouse
    cursor.execute(
        "SELECT count(*) FROM dw.dim_module WHERE code_module = 'BD01'",
        )
    assert cursor.fetchone()[0] == 1          # only Informatique so far

    cursor.execute(
        "INSERT INTO staging.modules_brut_mathematiques (code_module, libelle_module, "
        "semestre, coefficient, credits, code_enseignant, departement, "
        "source_systeme) VALUES ('BD01', 'Bases de données', 'S1', '2', "
        "'4', 'ENSMAT01', 'Mathematiques', 'synthetic_test')",
        )
    _run_script(cursor, "02_populate_dimensions.sql")

    cursor.execute(
        "SELECT dd.code_departement FROM dw.dim_module m "
        "JOIN dw.dim_departement dd "
        "  ON dd.departement_key = m.departement_key "
        "WHERE m.code_module = 'BD01' ORDER BY dd.code_departement",
        )
    assert [row[0] for row in cursor.fetchall()] == ["INFO", "MAT"]

    # Reloading the SAME pair does not duplicate the member (keep-first
    # staging dedupe + upsert on the composite natural key).
    _run_script(cursor, "02_populate_dimensions.sql")
    cursor.execute(
        "SELECT count(*) FROM dw.dim_module WHERE code_module = 'BD01'",
        )
    assert cursor.fetchone()[0] == 2

    # The composite UNIQUE constraint really rejects a duplicate pair.
    cursor.execute("SELECT departement_key FROM dw.dim_departement "
                   "WHERE code_departement = 'MAT'")
    mat_key = cursor.fetchone()[0]
    with pytest.raises(psycopg2.errors.UniqueViolation):
        cursor.execute(
            "INSERT INTO dw.dim_module (code_module, departement_key) "
            "VALUES ('BD01', %s)", (mat_key,))
    cursor.connection.rollback()

    # Cleanup: back to the TP-sample-only state.
    cursor.execute(
        "DELETE FROM staging.modules_brut_mathematiques WHERE source_systeme = "
        "'synthetic_test'")
    cursor.execute(
        "DELETE FROM dw.dim_module m USING dw.dim_departement dd "
        "WHERE m.departement_key = dd.departement_key "
        "AND dd.code_departement = 'MAT' AND m.code_module = 'BD01'",
        )
    _run_script(cursor, "02_populate_dimensions.sql")
    cursor.execute(
        "SELECT count(*) FROM dw.dim_module WHERE code_module = 'BD01'",
        )
    assert cursor.fetchone()[0] == 1


def test_missing_dimension_match_is_quarantined_not_lost(warehouse):
    """A note with an unknown matricule goes to rejets BEFORE the facts."""
    cursor = warehouse
    cursor.execute(
        "INSERT INTO staging.notes_brut_informatique (id_note, matricule, departement, "
        "code_module, annee_universitaire, semestre, note, session, "
        "source_systeme) VALUES ('999', 'ZZZ999', 'Informatique', 'BD01', "
        "'2024-2025', 'S1', '12.00', 'Normale', 'synthetic_test')",
        )
    _run_script(cursor, "03_populate_facts.sql")

    cursor.execute(
        "SELECT raison FROM staging.rejets_warehouse WHERE matricule = "
        "'ZZZ999'")
    assert cursor.fetchone()[0] == "etudiant_inconnu"
    cursor.execute(
        "SELECT count(*) FROM dw.fact_resultat f JOIN dw.dim_etudiant e "
        "ON e.etudiant_key = f.etudiant_key WHERE e.matricule = 'ZZZ999'",
        )
    assert cursor.fetchone()[0] == 0

    # Cleanup: the rejets report regenerates itself from staging.
    cursor.execute(
        "DELETE FROM staging.notes_brut_informatique WHERE matricule = 'ZZZ999'",
        )
    _run_script(cursor, "03_populate_facts.sql")
    cursor.execute(
        "SELECT count(*) FROM staging.rejets_warehouse")
    assert cursor.fetchone()[0] == 0


def test_invalid_note_is_quarantined_never_invented(warehouse):
    cursor = warehouse
    cursor.execute(
        "INSERT INTO staging.notes_brut_informatique (id_note, matricule, departement, "
        "code_module, annee_universitaire, semestre, note, session, "
        "source_systeme) VALUES ('998', 'INF001', 'Informatique', 'BD01', "
        "'2024-2025', 'S1', '25.00', 'Normale', 'synthetic_test')",
        )
    _run_script(cursor, "03_populate_facts.sql")
    cursor.execute(
        "SELECT raison FROM staging.rejets_warehouse WHERE valeur = '25.00'",
        )
    assert cursor.fetchone()[0] == "note_invalide"
    cursor.execute(
        "SELECT count(*) FROM dw.fact_resultat WHERE note_obtenue > 20",
        )
    assert cursor.fetchone()[0] == 0
    cursor.execute(
        "DELETE FROM staging.notes_brut_informatique WHERE id_note = '998'",
        )
    _run_script(cursor, "03_populate_facts.sql")
    assert _problem_counts(cursor) == {}


def test_final_validation_reports_zero_problems(warehouse):
    assert _problem_counts(warehouse) == {}


def test_tp_kpi_query_reussite_par_departement(warehouse):
    """The TP's own KPI query runs on the loaded warehouse."""
    cursor = warehouse
    cursor.execute(
        "SELECT d.nom_departement, "
        "ROUND(100.0 * SUM(CASE WHEN f.note_obtenue >= 10 THEN 1 ELSE 0 END) "
        "/ NULLIF(COUNT(*), 0), 2) AS taux_reussite_pct "
        "FROM dw.fact_resultat f "
        "JOIN dw.dim_departement d ON d.departement_key = f.departement_key "
        "GROUP BY d.nom_departement ORDER BY d.nom_departement",
        )
    rows = cursor.fetchall()
    assert len(rows) == 4
    taux = {row[0]: float(row[1]) for row in rows}
    # Informatique: 14.5, 11.0, 16.0 >= 10; 8.0 -> 3 of 4 = 75%.
    assert taux["Informatique"] == 75.0
    # Mathematiques: 13, 15 >= 10; 9.5, 7 -> 2 of 4 = 50%.
    assert taux["Mathematiques"] == 50.0
    # Economie: 12.5, 14 >= 10; 9 -> 2 of 3 = 66.67%.
    assert taux["Economie"] == 66.67
    # Genie civil: 13.5 >= 10; 7.5 -> 1 of 2 = 50%.
    assert taux["Genie civil"] == 50.0
