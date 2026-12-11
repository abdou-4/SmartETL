-- ===========================================================================
-- 01_create_staging.sql - staging zone of the university TP
--
-- Creates the PostgreSQL staging schema and tables that the SmartETL
-- Multi-Flow configuration (examples/university_dw/university_dw.yaml)
-- loads into. Run BEFORE any flow, right after 00_create_dw_schema.sql.
--
-- Layout note (documented, TP-compatible):
--   The TP prints ONE staging table per entity (section 4.4: e.g.
--   staging.etudiants_brut). SmartETL Multi-Flow never lets two flows
--   write the same destination table (and two sequential refreshes on one
--   table would erase each other), so the staging zone keeps ONE TABLE PER
--   DEPARTMENT per entity, each with EXACTLY the TP's column template
--   (raw TEXT columns + source_systeme + date_extraction). The
--   staging.v_*_brut views at the end of this script union the four
--   department tables back into the one-per-entity view the SQL scripts
--   (02/03/04) read.
--
-- Table design follows the TP:
--   - the column template of every *_brut table is the TP's OWN DDL
--     (TP 5, section 4.4: etudiants_brut), reproduced exactly;
--   - staging.log_etl is the TP's DDL VERBATIM (section 4.4);
--   - the rejection table and the department mapping are clearly marked
--     extensions (the TP requires a rejection mechanism, section 4.2/4.5,
--     but supplies no DDL for it).
--
-- The staging zone is a FULL SNAPSHOT ("zone temporaire", TP 1.1): the
-- SmartETL flows load with mode "refresh" (one transaction, rollback on
-- error), so re-running a flow never duplicates staging rows and
-- date_extraction always reflects the latest run.
--
-- Idempotent: IF NOT EXISTS / CREATE OR REPLACE everywhere.
-- Never contains passwords or DSNs.
-- ===========================================================================

BEGIN;

CREATE SCHEMA IF NOT EXISTS staging;

-- ---------------------------------------------------------------------------
-- Department name -> (code, label) mapping - DOCUMENTED ASSUMPTION.
--
-- The TP sources carry department NAMES only, but dw.dim_departement
-- requires a unique code_departement; the TP itself orders a unique
-- name-to-code mapping and gives one example: "« Maths » → « MAT »"
-- (TP 4.2). The codes below follow that example pattern and are the only
-- invented values in this package - edit them HERE (single place) if your
-- university provides official codes, then re-run this script and
-- 02_populate_dimensions.sql. "faculte" is not supplied by any TP source
-- and stays NULL (the TP column is nullable).
--
-- The table is an UPSERT seed: re-running this script updates the codes
-- without touching anything else.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.departement_mapping (
  nom_normalise TEXT PRIMARY KEY,     -- lower(trim(departement)) as staged
  code_departement TEXT NOT NULL,     -- several names MAY share one code
  nom_departement TEXT NOT NULL       -- (the alias 'maths' -> MAT, TP 4.2)
);

INSERT INTO staging.departement_mapping
  (nom_normalise, code_departement, nom_departement)
VALUES
  ('informatique',  'INFO', 'Informatique'),
  ('mathematiques', 'MAT',  'Mathematiques'),
  ('maths',         'MAT',  'Mathematiques'),  -- TP 4.2 example alias
  ('economie',      'ECO',  'Economie'),
  ('genie civil',   'GC',   'Genie civil')
ON CONFLICT (nom_normalise) DO UPDATE
  SET code_departement = EXCLUDED.code_departement,
      nom_departement = EXCLUDED.nom_departement;

-- ---------------------------------------------------------------------------
-- Raw students - the TP 4.4 etudiants_brut column template, one table per
-- department source system (MySQL / CSV / Excel / MongoDB).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.etudiants_brut_informatique (
  matricule TEXT,
  nom TEXT,
  prenom TEXT,
  date_naissance TEXT,
  departement TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.etudiants_brut_mathematiques (
  matricule TEXT,
  nom TEXT,
  prenom TEXT,
  date_naissance TEXT,
  departement TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.etudiants_brut_economie (
  matricule TEXT,
  nom TEXT,
  prenom TEXT,
  date_naissance TEXT,
  departement TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.etudiants_brut_geniecivil (
  matricule TEXT,
  nom TEXT,
  prenom TEXT,
  date_naissance TEXT,
  departement TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ---------------------------------------------------------------------------
-- Raw notes - one table per department source system. id_note (MySQL/CSV/
-- Excel identifier, TP 2.1-2.3) and id_evaluation (MongoDB identifier,
-- TP 2.4) are BOTH kept, each NULL where the source does not use it.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.notes_brut_informatique (
  id_note TEXT,
  id_evaluation TEXT,
  matricule TEXT,
  departement TEXT,
  code_module TEXT,
  annee_universitaire TEXT,
  semestre TEXT,
  note TEXT,
  session TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.notes_brut_mathematiques (
  id_note TEXT,
  id_evaluation TEXT,
  matricule TEXT,
  departement TEXT,
  code_module TEXT,
  annee_universitaire TEXT,
  semestre TEXT,
  note TEXT,
  session TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.notes_brut_economie (
  id_note TEXT,
  id_evaluation TEXT,
  matricule TEXT,
  departement TEXT,
  code_module TEXT,
  annee_universitaire TEXT,
  semestre TEXT,
  note TEXT,
  session TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.notes_brut_geniecivil (
  id_note TEXT,
  id_evaluation TEXT,
  matricule TEXT,
  departement TEXT,
  code_module TEXT,
  annee_universitaire TEXT,
  semestre TEXT,
  note TEXT,
  session TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ---------------------------------------------------------------------------
-- Raw teachers - one table per department source system.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.enseignants_brut_informatique (
  code_enseignant TEXT,
  nom TEXT,
  prenom TEXT,
  grade TEXT,
  departement TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.enseignants_brut_mathematiques (
  code_enseignant TEXT,
  nom TEXT,
  prenom TEXT,
  grade TEXT,
  departement TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.enseignants_brut_economie (
  code_enseignant TEXT,
  nom TEXT,
  prenom TEXT,
  grade TEXT,
  departement TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.enseignants_brut_geniecivil (
  code_enseignant TEXT,
  nom TEXT,
  prenom TEXT,
  grade TEXT,
  departement TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ---------------------------------------------------------------------------
-- Raw modules - one table per department source system. departement is
-- filled by the flow (the MySQL/CSV/Excel module files carry no department
-- column - the TP assigns each file to one department; MongoDB GC modules
-- arrive through the optional seed
-- sql/99_optional_geniecivil_nested_modules.sql).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.modules_brut_informatique (
  code_module TEXT,
  libelle_module TEXT,
  semestre TEXT,
  coefficient TEXT,
  credits TEXT,
  code_enseignant TEXT,
  departement TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.modules_brut_mathematiques (
  code_module TEXT,
  libelle_module TEXT,
  semestre TEXT,
  coefficient TEXT,
  credits TEXT,
  code_enseignant TEXT,
  departement TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.modules_brut_economie (
  code_module TEXT,
  libelle_module TEXT,
  semestre TEXT,
  coefficient TEXT,
  credits TEXT,
  code_enseignant TEXT,
  departement TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.modules_brut_geniecivil (
  code_module TEXT,
  libelle_module TEXT,
  semestre TEXT,
  coefficient TEXT,
  credits TEXT,
  code_enseignant TEXT,
  departement TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ---------------------------------------------------------------------------
-- Common absences file (TP 2.6): spans ALL departments in ONE file, loaded
-- by ONE flow - no department column; the SQL scripts resolve it through
-- the student matricule.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.absences_brut (
  matricule TEXT,
  code_module TEXT,
  annee_universitaire TEXT,
  semestre TEXT,
  heures_prevues TEXT,
  heures_absence TEXT,
  source_systeme TEXT,
  date_extraction TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ---------------------------------------------------------------------------
-- TP 5, section 4.4 (verbatim DDL) - ETL journal.
-- NOTE: SmartETL journals runs in its own logs and run summaries; this TP
-- table stays manual/optional (documented in the README).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.log_etl (
  log_id BIGSERIAL PRIMARY KEY,
  nom_flux VARCHAR(100),
  source_systeme VARCHAR(50),
  debut TIMESTAMP,
  fin TIMESTAMP,
  lignes_lues INT,
  lignes_chargees INT,
  lignes_rejetees INT,
  statut VARCHAR(20),
  message TEXT
);

-- ---------------------------------------------------------------------------
-- Rejection / quarantine table (TP 4.2 "mettre en quarantaine et
-- documenter les lignes", TP 4.5 "traitement de gestion des rejets").
-- The TP requires a rejection mechanism but supplies no DDL for it; this
-- minimal, clearly marked extension keeps every rejected source row with
-- its reason. It is a DERIVED report table: 03_populate_facts.sql
-- regenerates its whole content on every run.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.rejets_warehouse (
  rejet_id BIGSERIAL PRIMARY KEY,
  table_source TEXT,
  raison TEXT,
  matricule TEXT,
  code_module TEXT,
  annee_universitaire TEXT,
  semestre TEXT,
  valeur TEXT,
  source_systeme TEXT,
  cree_le TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ---------------------------------------------------------------------------
-- One-per-entity views over the per-department tables - what the SQL
-- scripts (02/03/04) read. CREATE OR REPLACE keeps them idempotent.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW staging.v_etudiants_brut AS
  SELECT * FROM staging.etudiants_brut_informatique
  UNION ALL SELECT * FROM staging.etudiants_brut_mathematiques
  UNION ALL SELECT * FROM staging.etudiants_brut_economie
  UNION ALL SELECT * FROM staging.etudiants_brut_geniecivil;

CREATE OR REPLACE VIEW staging.v_notes_brut AS
  SELECT * FROM staging.notes_brut_informatique
  UNION ALL SELECT * FROM staging.notes_brut_mathematiques
  UNION ALL SELECT * FROM staging.notes_brut_economie
  UNION ALL SELECT * FROM staging.notes_brut_geniecivil;

CREATE OR REPLACE VIEW staging.v_enseignants_brut AS
  SELECT * FROM staging.enseignants_brut_informatique
  UNION ALL SELECT * FROM staging.enseignants_brut_mathematiques
  UNION ALL SELECT * FROM staging.enseignants_brut_economie
  UNION ALL SELECT * FROM staging.enseignants_brut_geniecivil;

CREATE OR REPLACE VIEW staging.v_modules_brut AS
  SELECT * FROM staging.modules_brut_informatique
  UNION ALL SELECT * FROM staging.modules_brut_mathematiques
  UNION ALL SELECT * FROM staging.modules_brut_economie
  UNION ALL SELECT * FROM staging.modules_brut_geniecivil;

COMMIT;
