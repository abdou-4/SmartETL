-- ===========================================================================
-- 00_create_dw_schema.sql - University Data Warehouse (TP 5, section 3.3)
--
-- Creates the target star schema "dw" of the TP in database dw_universite.
--
-- Run order: this file first, then 01_create_staging.sql, then the SmartETL
-- staging flows, then 02_populate_dimensions.sql, 03_populate_facts.sql and
-- 04_validate_warehouse.sql.
--
-- Idempotent: every statement uses IF NOT EXISTS / DO-block guards, so the
-- script can be re-run safely.
--
-- NEVER put passwords or DSNs in this file.
-- ===========================================================================

BEGIN;

CREATE SCHEMA IF NOT EXISTS dw;

-- ---------------------------------------------------------------------------
-- Dimensions. Column names, types and constraints follow the TP DDL
-- (TP 5, section 3.3) - the surrogate keys (departement_key, etudiant_key,
-- module_key, enseignant_key, temps_key, session_key) are PostgreSQL-owned
-- SERIAL columns, exactly as the TP requires.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS dw.dim_departement (
  departement_key SERIAL PRIMARY KEY,
  code_departement VARCHAR(20) UNIQUE NOT NULL,
  nom_departement VARCHAR(100) NOT NULL,
  faculte VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS dw.dim_etudiant (
  etudiant_key SERIAL PRIMARY KEY,
  matricule VARCHAR(30) UNIQUE NOT NULL,
  nom VARCHAR(80),
  prenom VARCHAR(80),
  date_naissance DATE,
  departement_key INT REFERENCES dw.dim_departement(departement_key)
);

CREATE TABLE IF NOT EXISTS dw.dim_enseignant (
  enseignant_key SERIAL PRIMARY KEY,
  code_enseignant VARCHAR(30) UNIQUE NOT NULL,
  nom VARCHAR(80),
  prenom VARCHAR(80),
  grade VARCHAR(60),
  departement_key INT REFERENCES dw.dim_departement(departement_key)
);

-- ---------------------------------------------------------------------------
-- dim_module - ONE DOCUMENTED ADAPTATION of the literal TP DDL.
--
-- The TP prints dim_module with a lone "code_module UNIQUE" and no
-- departement_key column. The SAME TP page adds ("À compléter"):
--
--   "Si un même code module existe dans plusieurs départements avec des
--    contenus différents, utiliser une clé métier composée (département +
--    code module) plutôt que le seul code module."
--
-- Module codes can therefore repeat across departments (never treat
-- code_module alone as globally unique), and the logical module identity is
-- (departement, code_module). This script implements that rule the way the
-- TP's own star schema does it elsewhere: dim_module references
-- dim_departement by its surrogate key and enforces
-- UNIQUE (departement_key, code_module). All other columns are unchanged.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_module (
  module_key SERIAL PRIMARY KEY,
  code_module VARCHAR(30) NOT NULL,
  libelle_module VARCHAR(120),
  coefficient NUMERIC(5,2) DEFAULT 1,
  credits NUMERIC(5,2),
  -- Adaptation (see the comment above): department of the module, so the
  -- business key is the pair (departement_key, code_module).
  departement_key INT REFERENCES dw.dim_departement(departement_key),
  -- Composite natural key: the same code_module MAY exist in two
  -- departments; the same pair may exist only once.
  UNIQUE (departement_key, code_module)
);

CREATE TABLE IF NOT EXISTS dw.dim_temps (
  temps_key SERIAL PRIMARY KEY,
  annee_universitaire VARCHAR(9) NOT NULL,
  annee_debut SMALLINT,
  semestre VARCHAR(5) NOT NULL,
  UNIQUE (annee_universitaire, semestre)
);

CREATE TABLE IF NOT EXISTS dw.dim_session (
  session_key SERIAL PRIMARY KEY,
  libelle_session VARCHAR(30) UNIQUE NOT NULL
);

-- ---------------------------------------------------------------------------
-- Fact tables - grain taken from the TP (section 3.1):
--   fact_resultat: one row = the result of ONE student for ONE module, ONE
--     semester, ONE academic year and ONE exam session
--     -> UNIQUE (etudiant_key, module_key, temps_key, session_key).
--   fact_absence: grain etudiant-module-semestre
--     -> UNIQUE (etudiant_key, module_key, temps_key).
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS dw.fact_resultat (
  resultat_key BIGSERIAL PRIMARY KEY,
  etudiant_key INT NOT NULL REFERENCES dw.dim_etudiant(etudiant_key),
  departement_key INT NOT NULL REFERENCES dw.dim_departement(departement_key),
  module_key INT NOT NULL REFERENCES dw.dim_module(module_key),
  enseignant_key INT REFERENCES dw.dim_enseignant(enseignant_key),
  temps_key INT NOT NULL REFERENCES dw.dim_temps(temps_key),
  session_key INT NOT NULL REFERENCES dw.dim_session(session_key),
  note_obtenue NUMERIC(5,2) NOT NULL,
  note_max NUMERIC(5,2) NOT NULL DEFAULT 20,
  coefficient NUMERIC(5,2) NOT NULL DEFAULT 1,
  valide BOOLEAN NOT NULL,
  source_systeme VARCHAR(30),
  date_chargement TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  CHECK (note_obtenue >= 0 AND note_obtenue <= note_max),
  UNIQUE(etudiant_key,module_key,temps_key,session_key)
);

CREATE TABLE IF NOT EXISTS dw.fact_absence (
  absence_key BIGSERIAL PRIMARY KEY,
  etudiant_key INT NOT NULL REFERENCES dw.dim_etudiant(etudiant_key),
  departement_key INT NOT NULL REFERENCES dw.dim_departement(departement_key),
  module_key INT NOT NULL REFERENCES dw.dim_module(module_key),
  temps_key INT NOT NULL REFERENCES dw.dim_temps(temps_key),
  heures_prevues NUMERIC(7,2) NOT NULL,
  heures_absence NUMERIC(7,2) NOT NULL,
  source_systeme VARCHAR(30),
  date_chargement TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  CHECK (heures_prevues >= 0),
  CHECK (heures_absence >= 0 AND heures_absence <= heures_prevues),
  UNIQUE(etudiant_key,module_key,temps_key)
);

CREATE INDEX IF NOT EXISTS idx_resultat_temps ON dw.fact_resultat(temps_key);
CREATE INDEX IF NOT EXISTS idx_resultat_departement ON dw.fact_resultat(departement_key);
CREATE INDEX IF NOT EXISTS idx_absence_temps ON dw.fact_absence(temps_key);

COMMIT;
