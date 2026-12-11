#!/usr/bin/env python3
"""Build the Excel workbook "economie.xlsx" of the TP (Département Économie).

Content taken from the TP document (TP 5, sections 2.3 and 2.5): the four
sheets Etudiants / Notes / Enseignants / Modules with the sample rows of the
Département Économie. The data is fictional TP sample data.

The Notes sheet stores the note "12,5" as a TEXT cell on purpose: the TP asks
the ETL to harmonise the French decimal comma ("Notes avec virgule décimale -
Convertir « 12,5 » en 12.5"). The whole-number notes (9, 14) are stored as
numbers, the way a French Excel user would typically leave them. Both forms
are handled by sql/03_populate_facts.sql.

Usage (from anywhere):

    python source_setup/make_economie_excel.py [output.xlsx]

The default output is "economie.xlsx" inside this source_setup directory;
SmartETL expects the workbook at examples/university_dw/data/economie.xlsx
(the flow configuration reads it from the data/ directory), so pass that
path or copy the file there after generation:

    python source_setup/make_economie_excel.py data/economie.xlsx
"""

from __future__ import annotations

import sys
from pathlib import Path

from openpyxl import Workbook


def build_workbook(output_path: Path) -> None:
    """Write the four TP sheets with the exact TP sample rows."""
    workbook = Workbook()

    # ---- Sheet "Etudiants" (TP 2.3) ------------------------------------- #
    sheet = workbook.active
    sheet.title = "Etudiants"
    sheet.append(["matricule", "nom", "prenom", "date_naissance",
                  "departement"])
    for row in [
        ("ECO001", "Rahmani", "Yasmine", "2003-05-09", "Economie"),
        ("ECO002", "Ferhat", "Adam", "2002-08-22", "Economie"),
        ("ECO003", "Belkacem", "Meriem", "2003-10-11", "Economie"),
    ]:
        sheet.append(list(row))

    # ---- Sheet "Notes" (TP 2.3) ----------------------------------------- #
    # "12,5" is a TEXT cell (the TP's decimal-comma case); 9 and 14 are
    # numeric cells, as a French Excel user would leave whole numbers.
    sheet = workbook.create_sheet("Notes")
    sheet.append(["id_note", "matricule", "code_module",
                  "annee_universitaire", "semestre", "note", "session"])
    sheet.append([201, "ECO001", "ECO01", "2024-2025", "S1", "12,5",
                  "Normale"])
    sheet.append([202, "ECO002", "ECO01", "2024-2025", "S1", 9, "Normale"])
    sheet.append([203, "ECO003", "ECO02", "2024-2025", "S1", 14, "Normale"])

    # ---- Sheet "Enseignants" (TP 2.5) ----------------------------------- #
    sheet = workbook.create_sheet("Enseignants")
    sheet.append(["code_enseignant", "nom", "prenom", "grade",
                  "departement"])
    for row in [
        ("ENSECO01", "Hadj", "Salima", "MCA", "Economie"),
        ("ENSECO02", "Amrani", "Walid", "MAA", "Economie"),
    ]:
        sheet.append(list(row))

    # ---- Sheet "Modules" (TP 2.5) --------------------------------------- #
    sheet = workbook.create_sheet("Modules")
    sheet.append(["code_module", "libelle_module", "semestre",
                  "coefficient", "credits", "code_enseignant"])
    for row in [
        ("ECO01", "Microeconomie", "S1", 3, 5, "ENSECO01"),
        ("ECO02", "Statistiques descriptives", "S1", 2, 4, "ENSECO02"),
    ]:
        sheet.append(list(row))

    workbook.save(output_path)
    print(f"Workbook written: {output_path}")


def main() -> None:
    default = Path(__file__).resolve().parent / "economie.xlsx"
    output = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else default
    build_workbook(output)


if __name__ == "__main__":
    main()
