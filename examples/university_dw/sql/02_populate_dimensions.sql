-- ===========================================================================
-- 02_populate_dimensions.sql - dimension loading (TP 5, sections 3.3 + 4.3)
--
-- Populates dw.dim_departement, dw.dim_enseignant, dw.dim_module,
-- dw.dim_etudiant, dw.dim_temps and dw.dim_session from the staging
-- tables that the SmartETL flows loaded. Run AFTER 00_create_dw_schema.sql,
-- 01_create_staging.sql and the staging flows; run BEFORE
-- 03_populate_facts.sql (TP 4.3: dimensions first, then the facts).
--
-- Key rules (all documented, none invented):
--   - Surrogate keys are PostgreSQL-owned SERIAL columns; this script never
--     touches them (the sequence assigns them).
--   - Natural/business keys are kept as separate columns for matching and
--     traceability: code_departement, matricule, code_enseignant,
--     (departement_key, code_module) for modules (composite - see the
--     00 script), (annee_universitaire, semestre), libelle_session.
--   - Matching is done ONLY on business keys, never on names
--     (TP 1.2: "Ne pas rapprocher des personnes uniquement sur leur nom").
--   - Idempotency: INSERT ... ON CONFLICT ... DO UPDATE on each natural
--     key - a second run updates the same dimension member instead of
--     duplicating it (TP 4.3 "stratégie d'upsert", TP 7 "Rejeu ETL").
--   - Duplicate staging rows on a business key: keep-first rule
--     (earliest date_extraction, then source_systeme), the duplicates are
--     reported by 04_validate_warehouse.sql (TP 4.2 "règle documentée").
--   - Department codes: the sources carry department NAMES only; the TP
--     (4.2) requires a unique mapping ("« Maths » → « MAT »"). The mapping
--     below follows the TP example pattern; adjust it here if your
--     university uses other codes (see the README, "Assumptions").
--
-- The whole script is ONE transaction: any failure rolls back everything.
-- Never contains passwords or DSNs.
-- ===========================================================================

BEGIN;

-- ---------------------------------------------------------------------------
-- Department name -> (code, label) mapping.
--
-- The mapping lives in staging.departement_mapping (created and seeded by
-- 01_create_staging.sql, with the TP "Maths -> MAT" example and the
-- DOCUMENTED ASSUMPTIONS explained there). The checks below fail loudly if
-- 01 was not run, instead of silently producing empty dimensions.
-- ---------------------------------------------------------------------------

DO $$
BEGIN
  IF to_regclass('staging.departement_mapping') IS NULL THEN
    RAISE EXCEPTION
      'staging.departement_mapping is missing - run 01_create_staging.sql '
      'first (it seeds the department name -> code mapping).';
  END IF;
END $$;

-- ---------------------------------------------------------------------------
-- 1) dim_departement - natural key: code_departement
-- ---------------------------------------------------------------------------
DO $$
DECLARE n integer;
BEGIN
  INSERT INTO dw.dim_departement (code_departement, nom_departement, faculte)
  SELECT DISTINCT ON (m.code_departement)
         m.code_departement, m.nom_departement, NULL::VARCHAR
  FROM (SELECT DISTINCT btrim(lower(d.departement)) AS nom
        FROM staging.v_etudiants_brut d WHERE d.departement IS NOT NULL
        UNION
        SELECT DISTINCT btrim(lower(d.departement))
        FROM staging.v_enseignants_brut d WHERE d.departement IS NOT NULL
        UNION
        SELECT DISTINCT btrim(lower(d.departement))
        FROM staging.v_modules_brut d WHERE d.departement IS NOT NULL) raw
  JOIN staging.departement_mapping m ON m.nom_normalise = raw.nom
  ORDER BY m.code_departement
  ON CONFLICT (code_departement) DO UPDATE
    SET nom_departement = EXCLUDED.nom_departement;
  GET DIAGNOSTICS n = ROW_COUNT;
  RAISE NOTICE 'dim_departement: % row(s) inserted or updated', n;
END $$;

-- ---------------------------------------------------------------------------
-- 2) dim_enseignant - natural key: code_enseignant (never the name)
-- ---------------------------------------------------------------------------
DO $$
DECLARE n integer;
BEGIN
  INSERT INTO dw.dim_enseignant (code_enseignant, nom, prenom, grade,
                                 departement_key)
  SELECT btrim(e.code_enseignant),
         btrim(e.nom), btrim(e.prenom), btrim(e.grade),
         dd.departement_key
  FROM (SELECT *, row_number() OVER (
                 PARTITION BY btrim(e0.code_enseignant)
                 ORDER BY e0.date_extraction, e0.source_systeme) AS rn
        FROM staging.v_enseignants_brut e0
        WHERE btrim(coalesce(e0.code_enseignant, '')) <> '') e
  JOIN staging.departement_mapping m
    ON m.nom_normalise = btrim(lower(e.departement))
  JOIN dw.dim_departement dd ON dd.code_departement = m.code_departement
  WHERE e.rn = 1
  ON CONFLICT (code_enseignant) DO UPDATE
    SET nom = EXCLUDED.nom,
        prenom = EXCLUDED.prenom,
        grade = EXCLUDED.grade,
        departement_key = EXCLUDED.departement_key;
  GET DIAGNOSTICS n = ROW_COUNT;
  RAISE NOTICE 'dim_enseignant: % row(s) inserted or updated', n;
END $$;

-- ---------------------------------------------------------------------------
-- 3) dim_module - COMPOSITE natural key (departement_key, code_module).
--    The same code_module in two departments is TWO dimension members; the
--    same pair twice is ONE member (updated). See 00_create_dw_schema.sql.
-- ---------------------------------------------------------------------------
DO $$
DECLARE n integer;
BEGIN
  INSERT INTO dw.dim_module (code_module, libelle_module, coefficient,
                             credits, departement_key)
  SELECT btrim(mo.code_module),
         btrim(mo.libelle_module),
         CASE WHEN btrim(coalesce(mo.coefficient, ''))
                   ~ '^[0-9]+([.,][0-9]+)?$'
              THEN REPLACE(btrim(mo.coefficient), ',', '.')::NUMERIC END,
         CASE WHEN btrim(coalesce(mo.credits, ''))
                   ~ '^[0-9]+([.,][0-9]+)?$'
              THEN REPLACE(btrim(mo.credits), ',', '.')::NUMERIC END,
         dd.departement_key
  FROM (SELECT *, row_number() OVER (
                 PARTITION BY btrim(lower(m0.departement)),
                               btrim(m0.code_module)
                 ORDER BY m0.date_extraction, m0.source_systeme) AS rn
        FROM staging.v_modules_brut m0
        WHERE btrim(coalesce(m0.code_module, '')) <> '') mo
  JOIN staging.departement_mapping m
    ON m.nom_normalise = btrim(lower(mo.departement))
  JOIN dw.dim_departement dd ON dd.code_departement = m.code_departement
  WHERE mo.rn = 1
  ON CONFLICT (departement_key, code_module) DO UPDATE
    SET libelle_module = EXCLUDED.libelle_module,
        coefficient = EXCLUDED.coefficient,
        credits = EXCLUDED.credits;
  GET DIAGNOSTICS n = ROW_COUNT;
  RAISE NOTICE 'dim_module: % row(s) inserted or updated', n;
END $$;

-- ---------------------------------------------------------------------------
-- 4) dim_etudiant - natural key: matricule (never the name, TP 1.2)
-- ---------------------------------------------------------------------------
DO $$
DECLARE n integer;
BEGIN
  INSERT INTO dw.dim_etudiant (matricule, nom, prenom, date_naissance,
                               departement_key)
  SELECT btrim(e.matricule),
         btrim(e.nom), btrim(e.prenom),
         CASE WHEN btrim(coalesce(e.date_naissance, ''))
                   ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
              THEN btrim(e.date_naissance)::DATE END,
         dd.departement_key
  FROM (SELECT *, row_number() OVER (
                 PARTITION BY btrim(e0.matricule)
                 ORDER BY e0.date_extraction, e0.source_systeme) AS rn
        FROM staging.v_etudiants_brut e0
        WHERE btrim(coalesce(e0.matricule, '')) <> '') e
  JOIN staging.departement_mapping m
    ON m.nom_normalise = btrim(lower(e.departement))
  JOIN dw.dim_departement dd ON dd.code_departement = m.code_departement
  WHERE e.rn = 1
  ON CONFLICT (matricule) DO UPDATE
    SET nom = EXCLUDED.nom,
        prenom = EXCLUDED.prenom,
        date_naissance = EXCLUDED.date_naissance,
        departement_key = EXCLUDED.departement_key;
  GET DIAGNOSTICS n = ROW_COUNT;
  RAISE NOTICE 'dim_etudiant: % row(s) inserted or updated', n;
END $$;

-- ---------------------------------------------------------------------------
-- 5) dim_temps - natural key: (annee_universitaire, semestre) (TP UNIQUE)
-- ---------------------------------------------------------------------------
DO $$
DECLARE n integer;
BEGIN
  INSERT INTO dw.dim_temps (annee_universitaire, annee_debut, semestre)
  SELECT btrim(t.annee_universitaire),
         CASE WHEN btrim(t.annee_universitaire)
                   ~ '^[0-9]{4}-[0-9]{4}$'
              THEN split_part(btrim(t.annee_universitaire), '-', 1)::SMALLINT
         END,
         btrim(t.semestre)
  FROM (SELECT DISTINCT btrim(annee_universitaire) AS annee_universitaire,
               btrim(semestre) AS semestre
        FROM (SELECT annee_universitaire, semestre
              FROM staging.v_notes_brut
              WHERE annee_universitaire IS NOT NULL AND semestre IS NOT NULL
              UNION
              SELECT annee_universitaire, semestre
              FROM staging.absences_brut
              WHERE annee_universitaire IS NOT NULL AND semestre IS NOT NULL
             ) u) t
  ON CONFLICT (annee_universitaire, semestre) DO UPDATE
    SET annee_debut = EXCLUDED.annee_debut;
  GET DIAGNOSTICS n = ROW_COUNT;
  RAISE NOTICE 'dim_temps: % row(s) inserted or updated', n;
END $$;

-- ---------------------------------------------------------------------------
-- 6) dim_session - natural key: libelle_session (TP: Normale / Rattrapage)
--    Case/spacing is normalised (TP 4.2 "Valeurs de session divergentes");
--    any value outside the two canonical labels is REPORTED by
--    04_validate_warehouse.sql.
-- ---------------------------------------------------------------------------
DO $$
DECLARE n integer;
BEGIN
  INSERT INTO dw.dim_session (libelle_session)
  SELECT DISTINCT INITCAP(btrim(session))
  FROM staging.v_notes_brut
  WHERE btrim(coalesce(session, '')) <> ''
  ON CONFLICT (libelle_session) DO NOTHING;
  GET DIAGNOSTICS n = ROW_COUNT;
  RAISE NOTICE 'dim_session: % row(s) inserted', n;
END $$;

COMMIT;
