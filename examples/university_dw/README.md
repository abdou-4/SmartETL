# University Data Warehouse example (TP 5) - SmartETL Multi-Flow staging + PostgreSQL SQL assets

This example connects **TP 5 - "Mise en place d'un Data Warehouse universitaire"**
to SmartETL. It is a reusable integration package, not a new product feature:

1. SmartETL extracts the four heterogeneous department sources of the TP and
   transforms them (Multi-Flow configuration `university_dw.yaml`).
2. SmartETL preserves the original business keys as strings (Phase A
   `string_columns`).
3. SmartETL loads raw/cleaned records into the PostgreSQL **staging** zone.
4. **PostgreSQL SQL scripts** (in `sql/`) populate the dimensions and generate
   the surrogate keys - SmartETL never executes these scripts and never
   generates surrogate keys itself.
5. The SQL scripts join staging to the dimensions on the original business
   keys and populate the fact tables.
6. A final SQL script checks missing dimension matches, orphan foreign keys
   and duplicate fact grain.

The TP document is the authority for every schema, identifier and business
rule below. Where a detail is NOT defined by the TP, it is marked
**ASSUMPTION** in this README and in the SQL comments.

## 0. Prerequisites

- PostgreSQL (the warehouse). The TP names the database `dw_universite`.
- The TP source systems you want to integrate:
  - MySQL database `src_informatique` - create it with
    `source_setup/mysql_informatique.sql` (verbatim TP sample data);
  - MongoDB database `src_geniecivil` - create it with
    `mongosh < source_setup/mongodb_geniecivil.js` (verbatim TP sample data);
  - the CSV files in `data/` (verbatim TP sample data);
  - the Excel workbook: generate it with
    `python source_setup/make_economie_excel.py data/economie.xlsx`
    (TP sample rows; the note "12,5" is stored as TEXT on purpose, so the
    decimal-comma transformation of the TP is actually exercised).
- The SmartETL project with Phases A-D (the example uses the Multi-Flow
  configuration model, flow-scoped CLI commands and Phase A
  `string_columns`).

All sample data is the FICTIONAL data printed in the TP document.

## 1. Required connections / environment variables

Names only - values live in the project `.env` file (never in YAML, never in
SQL, never committed):

| Variable            | Meaning                                            | Example shape (placeholder, not a real DSN)              |
|---------------------|----------------------------------------------------|----------------------------------------------------------|
| `UNIV_MYSQL_DSN`    | MySQL source system of the Informatique department | `mysql+pymysql://USER:PASSWORD@HOST:3306/src_informatique` |
| `UNIV_MONGO_URI`    | MongoDB source of the Genie civil department       | `mongodb://HOST:27017`                                   |
| `UNIV_POSTGRES_DSN` | PostgreSQL warehouse (staging + dw schemas)        | `postgresql+psycopg2://USER:PASSWORD@HOST:5432/dw_universite` |

The SQL scripts read NO credentials and NO DSNs: you run them with your own
psql/pgAdmin session.

## 2. Configure and run the SmartETL flows

The Multi-Flow configuration `university_dw.yaml` contains 16 flows, one
staging-table load each. From the project root:

```bash
# validate the whole Multi-Flow configuration (no database touched)
uv run python etl.py validate-config --config examples/university_dw/university_dw.yaml

# run ONE flow (recommended the first time)
uv run python etl.py run --config examples/university_dw/university_dw.yaml \
    --flow students_mathematiques --confirm-refresh

# run every flow, sequentially, in configured order
uv run python etl.py run --config examples/university_dw/university_dw.yaml \
    --confirm-refresh
```

Flow-to-staging mapping (one staging TABLE PER DEPARTMENT - the Multi-Flow
engine never lets two flows write the same destination table, and
`sql/01_create_staging.sql` unions the four department tables into the
`staging.v_*_brut` views that the SQL scripts read):

| Flow                        | Source (TP section)                    | Staging table                        |
|-----------------------------|----------------------------------------|--------------------------------------|
| `students_informatique`     | MySQL `etudiants` (2.1)                | `staging.etudiants_brut_informatique` |
| `notes_informatique`        | MySQL `notes` (2.1)                    | `staging.notes_brut_informatique`     |
| `enseignants_informatique`  | MySQL `enseignants` (2.5)              | `staging.enseignants_brut_informatique` |
| `modules_informatique`      | MySQL `modules` (2.5)                  | `staging.modules_brut_informatique`   |
| `students_mathematiques`    | CSV `etudiants_math.csv` (2.2)         | `staging.etudiants_brut_mathematiques` |
| `notes_mathematiques`       | CSV `notes_math.csv` (2.2)             | `staging.notes_brut_mathematiques`    |
| `enseignants_mathematiques` | CSV `enseignants_math.csv` (2.5)       | `staging.enseignants_brut_mathematiques` |
| `modules_mathematiques`     | CSV `modules_math.csv` (2.5)           | `staging.modules_brut_mathematiques`  |
| `students_economie`         | Excel sheet `Etudiants` (2.3)          | `staging.etudiants_brut_economie`     |
| `notes_economie`            | Excel sheet `Notes` (2.3)              | `staging.notes_brut_economie`         |
| `enseignants_economie`      | Excel sheet `Enseignants` (2.5)        | `staging.enseignants_brut_economie`   |
| `modules_economie`          | Excel sheet `Modules` (2.5)            | `staging.modules_brut_economie`       |
| `students_geniecivil`       | MongoDB `evaluations`, identity fields (2.4) | `staging.etudiants_brut_geniecivil` |
| `notes_geniecivil`          | MongoDB `evaluations`, note fields (2.4)     | `staging.notes_brut_geniecivil`     |
| `enseignants_geniecivil`    | MongoDB `enseignants_modules`, teacher fields only (2.5) | `staging.enseignants_brut_geniecivil` |
| `absences`                  | CSV `absences.csv` (2.6)               | `staging.absences_brut`               |

Load mode: every staging flow uses `mode: "refresh"` - the TP defines the
staging zone as TEMPORARY ("zone temporaire", TP 1.1), a full snapshot per
run; refresh replaces the table content in ONE transaction (rollback on
error), so re-running a flow never duplicates staging rows. The `--confirm-refresh`
flag (or the UI confirmation) is required each time, because refresh is
destructive by design. No flow uses append/upsert: the TP keeps no staging
history and no batch/run identifier column in its staging DDL.

Business keys preserved with `string_columns` (Phase A):

- `matricule` in every student/notes/absences flow (e.g. `INF001`, `001`);
- `code_enseignant` in every teacher/module flow (e.g. `ENSINF01`);
- `code_module` in every notes/module/absences flow (e.g. `BD01`);
- `id_note` / `id_evaluation` in the notes flows (kept in two separate
  staging columns, each NULL where the source does not use it).

Deterministic transforms only: `add_column` stamps `source_systeme`
(traceability, TP 4.1 "conserver le nom de la source") and, where the TP
source file carries no department column, the department of that source
system (needed for the composite module key - see section 5).

Quality: the configuration carries ONE project-level rule
(`duplicate_rows`, `report_only`). The current Multi-Flow model has no
per-flow quality section (a flow accepts only name/sources/transforms/
target/targets/execution), so per-flow business-key uniqueness is enforced
by the SQL scripts instead; `quality-check --flow <name>` judges the
selected flow with the project-level rules.

## 3. Verify the staging rows

```bash
uv run python etl.py profile --config examples/university_dw/university_dw.yaml \
    --flow notes_mathematiques
uv run python etl.py inspect-source --config examples/university_dw/university_dw.yaml \
    --flow notes_mathematiques
```

Or with SQL, after the flows:

```sql
SELECT source_systeme, count(*) FROM staging.v_notes_brut GROUP BY 1;
SELECT matricule, date_extraction FROM staging.v_etudiants_brut ORDER BY matricule;
```

## 4. Execute the PostgreSQL SQL scripts (in this order)

Run them with psql/pgAdmin against `dw_universite` (never through SmartETL):

1. `sql/00_create_dw_schema.sql` - the star schema of the TP (section 3.3),
   with ONE documented adaptation: `dim_module` carries `departement_key`
   and `UNIQUE (departement_key, code_module)` - see section 5.
2. `sql/01_create_staging.sql` - the TP staging DDL (section 4.4, verbatim
   `etudiants_brut` + `log_etl`), the sibling raw tables in the same
   pattern, the rejection table and the department name->code mapping seed.
3. **Run the SmartETL flows** (section 2 above).
4. `sql/99_optional_geniecivil_nested_modules.sql` - OPTIONAL, clearly
   marked; stages the two GC module rows of the TP sample (see section 7).
5. `sql/02_populate_dimensions.sql` - dimensions first (TP 4.3), idempotent
   upserts on the natural keys.
6. `sql/03_populate_facts.sql` - surrogate-key resolution through explicit
   joins + fact inserts, quarantining every unresolved staging row.
7. `sql/04_validate_warehouse.sql` - one labelled result set of integrity
   and duplicate-grain checks; every `problem` count must be 0.

Every script is transactional (all-or-nothing) and idempotent: re-running
02/03 after a replay produces NO new dimension member and NO duplicate fact
(TP 7: "une deuxieme execution ne doit pas dupliquer les faits").

## 5. Surrogate keys: generation and resolution

- The surrogate keys (`etudiant_key`, `departement_key`, `module_key`,
  `enseignant_key`, `temps_key`, `session_key` - the exact TP names) are
  PostgreSQL-owned `SERIAL` columns (TP DDL). Nothing in SmartETL or in the
  SQL scripts ever sets them by hand.
- Dimensions are matched on NATURAL keys only, never on names (TP 1.2):
  `matricule`, `code_enseignant`, `(departement_key, code_module)`,
  `(annee_universitaire, semestre)`, `libelle_session`, `code_departement`.
- Facts are resolved through explicit joins from the staging business keys
  to the dimensions; the resolved surrogate keys are written into the fact
  rows.
- Module identity is the COMPOSITE `(departement, code_module)`. The TP
  prints `dim_module` with a lone `code_module UNIQUE` but immediately adds
  ("A completer"): "Si un meme code module existe dans plusieurs
  departements avec des contenus differents, utiliser une cle metier
  composee (departement + code module)". The SQL package implements that
  rule: `dim_module` gains `departement_key` and
  `UNIQUE (departement_key, code_module)`, and no script ever matches a
  module by `code_module` alone. Example: a `BD01` of Informatique and a
  `BD01` of Mathematiques are TWO dimension members; reloading the same
  pair does NOT duplicate the member (automated test provided).
- `fact_resultat.enseignant_key` is resolved through the module's
  responsible teacher (`code_enseignant` of the module source, TP 4.3) and
  stays NULL when unknown, exactly as the nullable TP column intends.
- `valide` is the TP pass threshold `note >= 10`; `note_max` is the TP
  default 20; the French decimal comma ("12,5") is converted in SQL
  (TP 4.2) - a non-numeric note is quarantined, never invented.

## 6. Run the integrity checks

Execute `sql/04_validate_warehouse.sql`. Interpretation:

- every row with `kind = 'problem'` and `value <> 0` is a finding; a healthy
  warehouse has zero such rows;
- the `info_*` rows are the row counts before/after loads (TP 7) - journal
  them per run;
- the detailed reason list of every rejected staging row lives in
  `staging.rejets_warehouse` (table, reason code, business keys, offending
  value): `matricule_manquant`, `departement_inconnu`, `etudiant_inconnu`,
  `module_inconnu`, `temps_inconnu`, `session_inconnue`, `note_invalide`,
  `heures_invalidees`.

## 7. Interpreting unresolved business-key matches

A staging row whose business key has no dimension member is NEVER silently
dropped by an inner join: `03_populate_facts.sql` writes it into
`staging.rejets_warehouse` BEFORE the fact insert, with the reason and the
offending value. Usual causes and remedies:

- `etudiant_inconnu`: the notes/absences file references a matricule that no
  student flow staged yet - run the student flows first, then 02+03 again.
- `module_inconnu`: the module of that department is not staged. For the
  Genie civil department this is EXPECTED unless you ran the optional
  `99_optional_geniecivil_nested_modules.sql` (see the known limitation
  below).
- `note_invalide` / `heures_invalidees`: the value is non-numeric, out of
  the TP range (0-20) or incoherent (absence > prevues). The row is
  quarantined, not repaired (TP 4.2: "ne pas inventer une note").
- `departement_inconnu`: a department name in the sources has no entry in
  `staging.departement_mapping` - add the alias there and re-run
  01 + 02 + 03.

## 8. Assumptions, known limitations, TP gaps

Assumptions (all also marked in the SQL comments):

- **ASSUMPTION - department codes.** The sources carry department NAMES
  only; `dim_departement` requires a unique `code_departement`. The TP gives
  one example ("Maths" -> "MAT"). The mapping follows that pattern
  (INFO/MAT/ECO/GC, in `staging.departement_mapping`, one place to edit).
- **ASSUMPTION - `faculte`.** No TP source supplies it; the column stays
  NULL (nullable in the TP DDL).
- **ASSUMPTION - department of a fact.** `fact_resultat.departement_key` is
  resolved through the MODULE's department; a student/module mismatch is
  reported by 04. `fact_absence.departement_key` is the STUDENT's
  department (the common absences file carries none).
- **Staging table shapes.** The TP supplies DDL only for `etudiants_brut`
  and `log_etl` (reproduced verbatim); the sibling raw tables follow the
  same declared TEXT + `source_systeme` + `date_extraction` pattern with
  the exact source field names.
- **`staging.log_etl` is not written by SmartETL.** The engine journals runs
  in its own logs/run summaries; writing the TP log table would need a
  run-stats destination that does not exist. Keep it manual/optional.

Known limitations:

- **MongoDB nested array.** The `enseignants_modules` collection stores the
  modules of each teacher in a nested array. SmartETL reads MongoDB with a
  find filter/projection and has no array-explode transform, so it stages
  the teacher rows but not the array. `99_optional_geniecivil_nested_modules.sql`
  stages the two GC module rows of the TP sample as a clearly marked manual
  alternative; without it the GC evaluations are quarantined as
  `module_inconnu` (visible, never silent).
- **Numeric identifiers lose zeros upstream.** If an upstream system stores
  an identifier NUMERICALLY (e.g. `001` became the number 1), the zeros are
  already lost before extraction; `string_columns` preserves what the
  source still holds and cannot reconstruct them. Excel cells must be
  stored as TEXT for exact preservation.
- **No parallel execution, no new connectors, no SQL execution from the
  app**: this package only configures existing SmartETL capabilities and
  ships standalone SQL files.

## 9. Tests

- `tests/test_phase_e_university_dw.py` - configuration validity, per-flow
  `string_columns` coverage, CSV/Excel/MongoDB business-key preservation
  (leading zeros), the MongoDB nested-array limitation, the Excel decimal
  comma.
- `tests/test_phase_e_sql_assets.py` - the full SQL package against a
  REAL disposable PostgreSQL database when `SMARTETL_TEST_POSTGRES_DSN` is
  set (dimension idempotency, composite module key across departments,
  missing-dimension quarantine, fact grain/FK integrity, decimal comma);
  skipped otherwise. Never run against your real TP database.

## 10. Streamlit visualization (Phase 6 - REMOVED in Phase 2)

Historical note: Phase 6 shipped a dedicated, University-specific Streamlit
page (`university_dw_viz.py`: read-only KPI dashboard, warehouse explorer,
star-schema lineage and validation views, registered in the sidebar as
`University DW`). As part of the Phase 2 architecture refactor that module
was REMOVED from SmartETL on purpose: the core must stay free of
business-domain logic, so the interface has SEVEN generic pages and NO
University-specific entry. `tests/test_phase6_university_dw_viz.py` was
removed with it.

What remains - and what this example is validated with - is the GENERIC
engine and CLI: the 16 flows are an ordinary Multi-Flow configuration that
`etl.py` runs and validates exactly like any other configuration file:

```bash
uv run python etl.py validate-config --config examples/university_dw/university_dw.yaml
uv run python etl.py run --config examples/university_dw/university_dw.yaml
```

Loading this (or any other) example-project configuration file from the
Streamlit interface is NOT available yet: the interface still opens the
fixed project-root `config.yaml`. Configuration/project selection in the
UI is planned for a future interface phase; until then, `app.CONFIG_PATH`
patching in the test suite is the only way the generic pages exercise
alternative configuration files.

The sections below document the REMOVED Phase 6 page for reference.

- **Overview** - live counts from `dw_universite` (departments, students,
  teachers, modules, evaluated results, absence records), staging row
  counts, the last fact-load timestamp, all six dimension counts, and the
  overall process diagram. A Streamlit execution summary is shown only when
  the current session contains University DW flow names; CLI runs are not
  visible to Streamlit.
- **KPI Dashboard** - the TP 5 formulas over the actual facts with
  filters (academic year, semester, department, module, session):
  success rate, failure rate, absence rate (strictly positive planned
  hours only), weighted general average, evaluated students, plus the
  four charts. `fact_absence` has NO session key, so the session filter
  is not applied to absence figures - documented in the UI.
- **Data Warehouse Explorer** - browse the destination schemas `dw` and
  `staging` only: column metadata, row counts, previews (100 rows by
  default, max 1000) and CSV download. Table names are validated against
  SQLAlchemy reflection; no arbitrary SQL can be entered.
- **Star Schema & Lineage** - the star schema from
  `sql/00_create_dw_schema.sql` (including the `dim_module` composite
  key `UNIQUE (departement_key, code_module)`) and the flow-level
  source-to-staging lineage derived from `university_dw.yaml`, plus the
  documented 99 optional Génie civil workaround.
- **Warehouse Validation** - runs the EXISTING read-only
  `sql/04_validate_warehouse.sql` (verified SELECT-only before
  execution) and interprets its `problem` / `info` rows.

Connection: the page reads `UNIV_POSTGRES_DSN` from the environment
(loaded by the existing `.env` mechanism in `app.py`); the DSN value is
never displayed or logged. Every query runs inside a
`SET TRANSACTION READ ONLY` transaction with bound parameters.

Important configuration distinction: the project-root `config.yaml` is
restored to the Phase 1 `integration_clients` example. The 16 University DW
flows remain in `examples/university_dw/university_dw.yaml` and are run
separately with:

```bash
uv run python etl.py run --config examples/university_dw/university_dw.yaml \
    --confirm-refresh
```

The removed University DW Streamlit page was visualization-only; it did
not run those flows or show their CLI execution history.

- `tests/test_phase6_university_dw_viz.py` (REMOVED with the page) covered
  sidebar registration, KPI formulas on sample data, zero-denominator
  handling, composite module identity, session-less absence filtering,
  schema/preview restrictions, missing-DSN empty state, validation
  interpretation, the read-only gate and the no-ETL boundary. No database
  was required.
