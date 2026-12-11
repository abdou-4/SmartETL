-- ===========================================================================
-- 04_validate_warehouse.sql - integrity and duplicate-grain checks
--                             (TP 5, sections 4.2 + 7; Phase E validation)
--
-- One labelled result set: every row is one check with its row count.
--   kind = 'problem' -> the count MUST be 0 for a healthy warehouse;
--   kind = 'info'    -> row counts / operational figures to journal.
--
-- Run after 03_populate_facts.sql, and again after any replay: a re-run of
-- the SQL package must not change any 'problem' count (idempotency).
--
-- Checks cover (TP 7 + Phase E validation queries):
--   - duplicate student matricules in staging / dimension;
--   - duplicate teacher business IDs in staging;
--   - duplicate module pairs (department, code_module) in staging;
--   - staging source rows that match no dimension (the rejected rows of
--     03 are the detailed list - this reports the rejets themselves);
--   - facts with missing dimension matches (TP's LEFT JOIN query);
--   - orphan dimension foreign keys (the FK constraints are REAL, so these
--     counts are 0 by construction - the queries document the invariant);
--   - duplicate fact rows according to the TP fact grain (TP query);
--   - notes out of range and incoherent absences (TP 7);
--   - student/module department mismatches;
--   - non-canonical session labels and malformed academic years;
--   - row counts before/after loads (info).
--
-- Read-only: this script never modifies data. Never contains DSNs.
-- ===========================================================================

WITH checks AS (
  -- ---------------- problem checks (MUST be 0) --------------------------

  SELECT 'duplicate_matricule_in_staging' AS check_name, 'problem' AS kind,
         count(*) AS value
  FROM (SELECT btrim(matricule) FROM staging.v_etudiants_brut
        WHERE btrim(coalesce(matricule, '')) <> ''
        GROUP BY 1 HAVING count(*) > 1) d

  UNION ALL
  SELECT 'duplicate_matricule_in_dim_etudiant', 'problem',
         count(*) FROM (
    SELECT matricule FROM dw.dim_etudiant
    GROUP BY matricule HAVING count(*) > 1) d

  UNION ALL
  SELECT 'duplicate_code_enseignant_in_staging', 'problem',
         count(*) FROM (
    SELECT btrim(code_enseignant) FROM staging.v_enseignants_brut
    WHERE btrim(coalesce(code_enseignant, '')) <> ''
    GROUP BY 1 HAVING count(*) > 1) d

  -- Module composite key: the same (department, code_module) pair may be
  -- staged twice only by a real duplicate; the same code_module in TWO
  -- departments is NOT a problem (see the dim_module composite key).
  UNION ALL
  SELECT 'duplicate_module_pair_in_staging', 'problem',
         count(*) FROM (
    SELECT btrim(lower(departement)), btrim(code_module)
    FROM staging.v_modules_brut
    WHERE btrim(coalesce(code_module, '')) <> ''
    GROUP BY 1, 2 HAVING count(*) > 1) d

  UNION ALL
  SELECT 'staging_departement_without_mapping', 'problem',
         count(*) FROM (
    SELECT DISTINCT btrim(lower(departement)) AS nom
    FROM (SELECT departement FROM staging.v_etudiants_brut
          WHERE departement IS NOT NULL
          UNION SELECT departement FROM staging.v_enseignants_brut
          WHERE departement IS NOT NULL
          UNION SELECT departement FROM staging.v_modules_brut
          WHERE departement IS NOT NULL) raw
    WHERE btrim(raw.departement) <> ''
      AND NOT EXISTS (SELECT 1 FROM staging.departement_mapping m
                      WHERE m.nom_normalise = btrim(lower(raw.departement)))) d

  UNION ALL
  SELECT 'module_staging_without_departement', 'problem',
         count(*) FROM staging.v_modules_brut
  WHERE btrim(coalesce(code_module, '')) <> ''
    AND btrim(coalesce(departement, '')) = ''

  UNION ALL
  SELECT 'etudiant_date_naissance_unparseable', 'problem',
         count(*) FROM staging.v_etudiants_brut
  WHERE btrim(coalesce(date_naissance, '')) <> ''
    AND btrim(date_naissance) !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'

  UNION ALL
  SELECT 'session_label_non_canonical', 'problem',
         count(*) FROM dw.dim_session
  WHERE libelle_session NOT IN ('Normale', 'Rattrapage')

  UNION ALL
  SELECT 'annee_universitaire_malformed', 'problem',
         count(*) FROM dw.dim_temps
  WHERE annee_universitaire !~ '^[0-9]{4}-[0-9]{4}$'

  -- TP 7: facts with missing dimension matches (LEFT JOIN queries).
  UNION ALL
  SELECT 'fact_resultat_missing_etudiant', 'problem',
         count(*) FROM dw.fact_resultat f
  LEFT JOIN dw.dim_etudiant e ON e.etudiant_key = f.etudiant_key
  WHERE e.etudiant_key IS NULL

  UNION ALL
  SELECT 'fact_resultat_missing_departement', 'problem',
         count(*) FROM dw.fact_resultat f
  LEFT JOIN dw.dim_departement d ON d.departement_key = f.departement_key
  WHERE d.departement_key IS NULL

  UNION ALL
  SELECT 'fact_resultat_missing_module', 'problem',
         count(*) FROM dw.fact_resultat f
  LEFT JOIN dw.dim_module m ON m.module_key = f.module_key
  WHERE m.module_key IS NULL

  UNION ALL
  SELECT 'fact_resultat_missing_enseignant', 'problem',
         count(*) FROM dw.fact_resultat f
  LEFT JOIN dw.dim_enseignant ens ON ens.enseignant_key = f.enseignant_key
  WHERE f.enseignant_key IS NOT NULL AND ens.enseignant_key IS NULL

  UNION ALL
  SELECT 'fact_resultat_missing_temps', 'problem',
         count(*) FROM dw.fact_resultat f
  LEFT JOIN dw.dim_temps t ON t.temps_key = f.temps_key
  WHERE t.temps_key IS NULL

  UNION ALL
  SELECT 'fact_resultat_missing_session', 'problem',
         count(*) FROM dw.fact_resultat f
  LEFT JOIN dw.dim_session s ON s.session_key = f.session_key
  WHERE s.session_key IS NULL

  UNION ALL
  SELECT 'fact_absence_missing_etudiant', 'problem',
         count(*) FROM dw.fact_absence a
  LEFT JOIN dw.dim_etudiant e ON e.etudiant_key = a.etudiant_key
  WHERE e.etudiant_key IS NULL

  UNION ALL
  SELECT 'fact_absence_missing_departement', 'problem',
         count(*) FROM dw.fact_absence a
  LEFT JOIN dw.dim_departement d ON d.departement_key = a.departement_key
  WHERE d.departement_key IS NULL

  UNION ALL
  SELECT 'fact_absence_missing_module', 'problem',
         count(*) FROM dw.fact_absence a
  LEFT JOIN dw.dim_module m ON m.module_key = a.module_key
  WHERE m.module_key IS NULL

  UNION ALL
  SELECT 'fact_absence_missing_temps', 'problem',
         count(*) FROM dw.fact_absence a
  LEFT JOIN dw.dim_temps t ON t.temps_key = a.temps_key
  WHERE t.temps_key IS NULL

  -- TP 7: duplicate fact rows according to the defined grain.
  UNION ALL
  SELECT 'duplicate_fact_resultat_grain', 'problem',
         count(*) FROM (
    SELECT etudiant_key, module_key, temps_key, session_key
    FROM dw.fact_resultat
    GROUP BY etudiant_key, module_key, temps_key, session_key
    HAVING count(*) > 1) d

  UNION ALL
  SELECT 'duplicate_fact_absence_grain', 'problem',
         count(*) FROM (
    SELECT etudiant_key, module_key, temps_key
    FROM dw.fact_absence
    GROUP BY etudiant_key, module_key, temps_key
    HAVING count(*) > 1) d

  -- TP 7: notes out of range / absences incoherent.
  UNION ALL
  SELECT 'fact_resultat_note_hors_limites', 'problem',
         count(*) FROM dw.fact_resultat
  WHERE note_obtenue < 0 OR note_obtenue > note_max

  UNION ALL
  SELECT 'fact_absence_heures_incoherentes', 'problem',
         count(*) FROM dw.fact_absence
  WHERE heures_absence > heures_prevues OR heures_prevues < 0
     OR heures_absence < 0

  -- Department coherence between the student's and the module's.
  UNION ALL
  SELECT 'fact_resultat_student_module_departement_mismatch', 'problem',
         count(*) FROM dw.fact_resultat f
  JOIN dw.dim_etudiant e ON e.etudiant_key = f.etudiant_key
  WHERE f.departement_key <> e.departement_key

  UNION ALL
  SELECT 'fact_resultat_module_departement_mismatch', 'problem',
         count(*) FROM dw.fact_resultat f
  JOIN dw.dim_module m ON m.module_key = f.module_key
  WHERE f.departement_key <> m.departement_key

  -- Rejected staging rows (detailed in staging.rejets_warehouse by 03).
  UNION ALL
  SELECT 'rejected_notes_rows', 'problem',
         count(*) FROM staging.rejets_warehouse WHERE table_source = 'notes_brut'

  UNION ALL
  SELECT 'rejected_absences_rows', 'problem',
         count(*) FROM staging.rejets_warehouse
  WHERE table_source = 'absences_brut'

  -- ---------------- info checks (operational counts) --------------------

  UNION ALL
  SELECT 'info_staging_etudiants_brut', 'info',
         count(*) FROM staging.v_etudiants_brut

  UNION ALL
  SELECT 'info_staging_notes_brut', 'info', count(*) FROM staging.v_notes_brut

  UNION ALL
  SELECT 'info_staging_enseignants_brut', 'info',
         count(*) FROM staging.v_enseignants_brut

  UNION ALL
  SELECT 'info_staging_modules_brut', 'info', count(*) FROM staging.v_modules_brut

  UNION ALL
  SELECT 'info_staging_absences_brut', 'info',
         count(*) FROM staging.absences_brut

  UNION ALL
  SELECT 'info_dim_departement', 'info', count(*) FROM dw.dim_departement

  UNION ALL
  SELECT 'info_dim_etudiant', 'info', count(*) FROM dw.dim_etudiant

  UNION ALL
  SELECT 'info_dim_enseignant', 'info', count(*) FROM dw.dim_enseignant

  UNION ALL
  SELECT 'info_dim_module', 'info', count(*) FROM dw.dim_module

  UNION ALL
  SELECT 'info_dim_temps', 'info', count(*) FROM dw.dim_temps

  UNION ALL
  SELECT 'info_dim_session', 'info', count(*) FROM dw.dim_session

  UNION ALL
  SELECT 'info_fact_resultat', 'info', count(*) FROM dw.fact_resultat

  UNION ALL
  SELECT 'info_fact_absence', 'info', count(*) FROM dw.fact_absence

  UNION ALL
  SELECT 'info_rejets_total', 'info', count(*) FROM staging.rejets_warehouse
)
SELECT check_name, kind, value
FROM checks
ORDER BY kind DESC, check_name;
