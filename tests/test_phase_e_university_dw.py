"""Phase E tests: University Data Warehouse example package (static part).

Covers the example package under examples/university_dw/ WITHOUT any
database:

- the Multi-Flow configuration validates end to end (16 flows, one staging
  load each) through the real Phase B validator;
- every flow declares Phase A 'string_columns' for its business keys and
  loads the staging schema with the deliberate 'refresh' mode;
- CSV extraction preserves business keys EXACTLY, including leading zeros
  ('001', '007'), only when 'string_columns' is configured - and shows the
  numeric-parsing risk when it is not;
- MongoDB TP documents flatten to the expected staging columns and keep
  'GC001' as text; the nested 'modules' array stays a LIST column - the
  documented engine limitation behind the optional 99 SQL seed;
- an identifier that an upstream system stored NUMERICALLY (7 for '007')
  cannot have its zeros recovered - Phase E's documented case;
- the Excel workbook builder writes the TP sample with the decimal-comma
  cell '12,5' as TEXT, and the Excel connector preserves it;
- a flow-level 'quality' section is REJECTED by the current Multi-Flow
  model - proving the documented project-level quality priority.

No server, no credential, no real database is touched.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from connectors.base import apply_string_columns  # noqa: E402
from connectors.csv_source import extract_csv  # noqa: E402
from connectors.excel_source import load_excel_sheet  # noqa: E402
from connectors.mongodb_source import documents_to_frame  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]
EXAMPLE_DIR = PROJECT_ROOT / "examples" / "university_dw"
CONFIG_PATH = EXAMPLE_DIR / "university_dw.yaml"

# The MongoDB documents of TP 2.4, verbatim.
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

EXPECTED_FLOW_NAMES = {
    "students_informatique", "notes_informatique",
    "enseignants_informatique", "modules_informatique",
    "students_mathematiques", "notes_mathematiques",
    "enseignants_mathematiques", "modules_mathematiques",
    "students_economie", "notes_economie",
    "enseignants_economie", "modules_economie",
    "students_geniecivil", "notes_geniecivil", "enseignants_geniecivil",
    "absences",
}


@pytest.fixture
def example_config(monkeypatch):
    """The validated example configuration with placeholder credentials."""
    monkeypatch.setenv("UNIV_MYSQL_DSN",
                       "mysql+pymysql://user:pw@localhost:3306/src_informatique")
    monkeypatch.setenv("UNIV_MONGO_URI", "mongodb://localhost:27017")
    monkeypatch.setenv("UNIV_POSTGRES_DSN",
                       "postgresql+psycopg2://user:pw@localhost:5432/dw_universite")
    config = etl.load_config(CONFIG_PATH)
    return etl.validate_config(config, CONFIG_PATH)


# --------------------------------------------------------------------------- #
# Configuration validity and Multi-Flow structure
# --------------------------------------------------------------------------- #


def test_example_config_validates_with_sixteen_flows(example_config):
    pipeline = example_config["pipeline"]
    assert pipeline["name"] == "university_dw"
    flow_names = [flow["name"] for flow in pipeline["flows"]]
    assert len(flow_names) == 16
    assert set(flow_names) == EXPECTED_FLOW_NAMES


def test_every_flow_targets_the_staging_schema_with_refresh_mode(
        example_config):
    for flow in example_config["pipeline"]["flows"]:
        target = flow["target"]
        assert target["type"] == "postgres", flow["name"]
        assert target["schema"] == "staging", flow["name"]
        # TP 1.1: the staging zone is temporary - a deliberate full
        # snapshot per run, documented in the example README.
        assert target["mode"] == "refresh", flow["name"]


def test_every_flow_declares_string_columns_for_its_business_keys(
        example_config):
    expected_keys = {
        "students": ["matricule"],
        "notes": ["matricule", "code_module"],
        "enseignants": ["code_enseignant"],
        "modules": ["code_module", "code_enseignant"],
        "absences": ["matricule", "code_module"],
    }
    for flow in example_config["pipeline"]["flows"]:
        prefix = next(key for key in expected_keys
                      if flow["name"].startswith(key) or flow["name"] == key)
        source = flow["sources"][0]
        assert "string_columns" in source, flow["name"]
        declared = list(source["string_columns"])
        for key in expected_keys[prefix]:
            assert key in declared, (flow["name"], key)


def test_notes_flows_also_declare_their_identifier_column(example_config):
    for flow in example_config["pipeline"]["flows"]:
        if not flow["name"].startswith("notes_"):
            continue
        declared = flow["sources"][0]["string_columns"]
        assert "id_note" in declared or "id_evaluation" in declared


def test_quality_stays_project_level_and_flows_reject_it():
    # The documented priority: the current Multi-Flow model has no
    # per-flow quality section; prove the validator really rejects it.
    document = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))
    assert "quality" in document["pipeline"]          # project level
    assert "quality" not in document["pipeline"]["flows"][0]
    document["pipeline"]["flows"][0]["quality"] = {"execution_mode": "report_only"}
    with pytest.raises(etl.ConfigError, match="unknown option"):
        etl.validate_config(document, CONFIG_PATH)


# --------------------------------------------------------------------------- #
# Phase A business-key preservation on the real example data
# --------------------------------------------------------------------------- #


def test_csv_leading_zeros_preserved_with_string_columns(tmp_path):
    csv_path = tmp_path / "ids.csv"
    csv_path.write_text(
        "matricule,code_module\n001,BD01\n007,ALG01\n", encoding="utf-8")
    frame = extract_csv(csv_path, ",", string_columns=["matricule",
                                                       "code_module"],
                        label="test")
    assert frame["matricule"].tolist() == ["001", "007"]
    assert frame["code_module"].tolist() == ["BD01", "ALG01"]


def test_csv_without_string_columns_loses_the_leading_zeros(tmp_path):
    # The documented risk: without the Phase A option the same file is
    # parsed numerically - exactly what string_columns prevents.
    csv_path = tmp_path / "ids.csv"
    csv_path.write_text("matricule,code_module\n001,BD01\n", encoding="utf-8")
    frame = extract_csv(csv_path, ",", label="test")
    assert frame["matricule"].tolist() == [1]


def test_mathematiques_csv_keeps_matricules_and_id_note_as_text():
    frame = extract_csv(EXAMPLE_DIR / "data" / "notes_math.csv", ",",
                        string_columns=["id_note", "matricule",
                                        "code_module"], label="test")
    assert frame["matricule"].tolist() == ["MAT001", "MAT001", "MAT002",
                                           "MAT003"]
    assert frame["id_note"].tolist() == ["101", "102", "103", "104"]
    assert frame["code_module"].tolist() == ["ANA01", "ALG02", "ANA01",
                                             "ANA01"]


def test_absences_csv_keeps_matricule_and_module_as_text():
    frame = extract_csv(EXAMPLE_DIR / "data" / "absences.csv", ",",
                        string_columns=["matricule", "code_module"],
                        label="test")
    assert frame["matricule"].tolist() == ["INF001", "INF002", "MAT001",
                                           "ECO001", "GC001"]
    # The hours are numeric MEASURES, not business keys - they are not
    # declared as string_columns and stay numbers.
    assert frame["heures_absence"].tolist() == [2, 6, 4, 0, 3]


def test_numeric_identifier_zeros_cannot_be_recovered_upstream():
    # An upstream system that stored '007' as the NUMBER 7 delivers 7;
    # string_columns makes it text ('7') but the zeros are already gone.
    frame = pd.DataFrame({"id_note": [7, 101], "matricule": ["INF001",
                                                             "INF002"],
                          "code_module": ["BD01", "ALG01"]})
    result = apply_string_columns(frame, ["id_note", "matricule",
                                          "code_module"], label="test",
                                  location="the simulated MySQL result")
    assert result["id_note"].tolist() == ["7", "101"]
    assert result["matricule"].tolist() == ["INF001", "INF002"]


def test_mongodb_tp_documents_flatten_and_preserve_the_matricule():
    frame = documents_to_frame(TP_GC_EVALUATIONS,
                               string_columns=["matricule", "code_module"],
                               label="test")
    assert frame["matricule"].tolist() == ["GC001", "GC002"]
    assert frame["id_evaluation"].tolist() == [301, 302]
    assert frame["departement"].tolist() == ["Genie civil", "Genie civil"]


def test_mongodb_nested_modules_array_stays_a_list_column():
    # The TP 2.5 collection stores modules NESTED in each teacher
    # document. The flatten keeps the array as one LIST column - it cannot
    # become one row per module without an array-explode transform, which
    # the engine does not have (documented limitation; the optional SQL
    # seed covers the TP sample rows).
    documents = [{
        "code_enseignant": "ENSGC01", "nom": "Brahimi", "prenom": "Nabil",
        "grade": "MCA", "departement": "Genie civil",
        "modules": [{"code_module": "MEC01",
                     "libelle_module": "Mecanique des structures",
                     "semestre": "S1", "coefficient": 3, "credits": 5}],
    }]
    frame = documents_to_frame(documents, string_columns=["code_enseignant"],
                               label="test")
    assert frame["code_enseignant"].tolist() == ["ENSGC01"]
    modules_cell = frame["modules"].iloc[0]
    assert isinstance(modules_cell, list)
    assert modules_cell[0]["code_module"] == "MEC01"


# --------------------------------------------------------------------------- #
# Excel workbook: TP sample, decimal comma preserved as TEXT
# --------------------------------------------------------------------------- #


def test_economie_excel_decimal_comma_text_cell_is_preserved(tmp_path):
    sys.path.insert(0, str(EXAMPLE_DIR / "source_setup"))
    try:
        from make_economie_excel import build_workbook
        workbook_path = tmp_path / "economie.xlsx"
        build_workbook(workbook_path)
    finally:
        sys.path.remove(str(EXAMPLE_DIR / "source_setup"))

    students, sheet_name, all_sheets = load_excel_sheet(
        workbook_path, sheet_name="Etudiants",
        string_columns=["matricule"], label="test")
    assert sheet_name == "Etudiants"
    assert set(all_sheets) == {"Etudiants", "Notes", "Enseignants",
                               "Modules"}
    assert students["matricule"].tolist() == ["ECO001", "ECO002", "ECO003"]

    notes, _, _ = load_excel_sheet(workbook_path, sheet_name="Notes",
                                   string_columns=["id_note", "matricule",
                                                   "code_module"],
                                   label="test")
    # '12,5' was written as a TEXT cell and stays exactly '12,5'; the
    # whole-number notes stay numeric (both handled by the SQL scripts).
    assert notes["note"].tolist() == ["12,5", 9, 14]
    assert notes["id_note"].tolist() == ["201", "202", "203"]
