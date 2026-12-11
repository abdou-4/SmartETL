-- ===========================================================================
-- 03_populate_facts.sql - fact loading with surrogate-key resolution
--                         (TP 5, sections 3.1 + 4.3)
--
-- Resolves the dimension surrogate keys through EXPLICIT joins on the
-- original business keys and loads dw.fact_resultat and dw.fact_absence
-- from the staging tables. Run AFTER 02_populate_dimensions.sql.
--
-- Grain (TP 3.1, enforced by the TP's own UNIQUE constraints):
--   fact_resultat: one row per (etudiant, module, semestre, annee, session)
--   fact_absence:  one row per (etudiant, module, semestre/temps)
--
-- Guarantees:
--   - No silent row loss: every staging row that cannot be fully resolved
--     (missing dimension member, invalid note, incoherent hours) is
--     WRITTEN to staging.rejets_warehouse with a documented reason BEFORE
--     the fact insert (TP 4.2 quarantine, TP 4.5 rejection handling).
--     Only fully resolved rows reach the fact tables (no inner-join loss).
--   - Surrogate keys: never generated here by hand - read from the
--     dimension tables through the business keys; module keys are ALWAYS
--     resolved with the composite key (departement_key, code_module),
--     NEVER by code_module alone.
--   - Idempotency: fact inserts use ON CONFLICT ... DO NOTHING on the
--     fact grain; a replay updates nothing and duplicates nothing
--     (TP 7: "une deuxième exécution ne doit pas dupliquer les faits").
--   - note_max is the TP default (20); the pass threshold for "valide" is
--     the TP KPI threshold note >= 10 (TP section 5 intro).
--   - fact_resultat.departement_key is resolved through the MODULE's
--     department (the evaluated teaching context); the coherence between
--     the student's department and the module's department is checked by
--     04_validate_warehouse.sql.
--   - enseignant_key is resolved from the module's responsible teacher
--     (code_enseignant of the module source, TP 4.3), NULL when unknown
--     (the TP fact column is nullable for exactly this case).
--   - French decimal commas in staged text ("12,5") are converted here
--     (TP 4.2); a value that is not a number is quarantined, never
--     invented.
--
-- The whole script is ONE transaction: any failure rolls back everything.
-- Never contains passwords or DSNs.
-- ===========================================================================

BEGIN;

-- Fail loudly when the prerequisites are missing (instead of silently
-- producing empty facts).
DO $$
BEGIN
  IF to_regclass('staging.departement_mapping') IS NULL
      OR to_regclass('dw.dim_departement') IS NULL THEN
    RAISE EXCEPTION
      'Prerequisites missing - run 01_create_staging.sql and '
      '02_populate_dimensions.sql first.';
  END IF;
END $$;

-- ---------------------------------------------------------------------------
-- 0) Regenerate the rejection report (derived table, see 01 script).
--    This DELETE only ever touches staging.rejets_warehouse - staging rows
--    and warehouse rows are never deleted here.
-- ---------------------------------------------------------------------------
DELETE FROM staging.rejets_warehouse;

-- ---------------------------------------------------------------------------
-- 1) Rejections of staging.v_notes_brut - evaluated BEFORE any fact insert.
--    Reason precedence (first match wins, one line per staging row):
--      matricule_manquant    - empty matricule in the staging row
--      departement_inconnu   - department name has no mapping (01 script)
--      etudiant_inconnu      - matricule has no dim_etudiant member
--      module_inconnu        - (departement, code_module) has no member
--      temps_inconnu         - (annee, semestre) has no dim_temps member
--      session_inconnue      - normalised label has no dim_session member
--      note_invalide         - note empty / non numeric / outside [0,20]
-- ---------------------------------------------------------------------------
WITH notes_typed AS (
  SELECT b.*,
         btrim(coalesce(b.matricule, ''))            AS matricule_clean,
         btrim(lower(coalesce(b.departement, '')))   AS departement_norm,
         btrim(coalesce(b.code_module, ''))          AS module_clean,
         btrim(coalesce(b.annee_universitaire, ''))  AS annee_clean,
         btrim(coalesce(b.semestre, ''))             AS semestre_clean,
         INITCAP(btrim(coalesce(b.session, '')))     AS session_norm,
         CASE WHEN btrim(coalesce(b.note, ''))
                   ~ '^[0-9]+([.,][0-9]+)?$'
              THEN REPLACE(btrim(b.note), ',', '.')::NUMERIC END AS note_num
  FROM staging.v_notes_brut b
),
notes_joined AS (
  SELECT n.*,
         dd.code_departement IS NOT NULL AS has_departement,
         e.etudiant_key,
         m.module_key,
         m.departement_key AS module_departement_key,
         t.temps_key,
         s.session_key
  FROM notes_typed n
  LEFT JOIN staging.departement_mapping mp
         ON mp.nom_normalise = n.departement_norm
  LEFT JOIN dw.dim_departement dd
         ON dd.code_departement = mp.code_departement
  LEFT JOIN dw.dim_etudiant e ON e.matricule = n.matricule_clean
  LEFT JOIN dw.dim_module m ON m.departement_key = dd.departement_key
                           AND m.code_module = n.module_clean
  LEFT JOIN dw.dim_temps t ON t.annee_universitaire = n.annee_clean
                          AND t.semestre = n.semestre_clean
  LEFT JOIN dw.dim_session s ON s.libelle_session = n.session_norm
)
INSERT INTO staging.rejets_warehouse (table_source, raison, matricule,
                                      code_module, annee_universitaire,
                                      semestre, valeur, source_systeme)
SELECT 'notes_brut',
       CASE
         WHEN matricule_clean = ''    THEN 'matricule_manquant'
         WHEN NOT has_departement     THEN 'departement_inconnu'
         WHEN etudiant_key IS NULL    THEN 'etudiant_inconnu'
         WHEN module_key IS NULL      THEN 'module_inconnu'
         WHEN temps_key IS NULL       THEN 'temps_inconnu'
         WHEN session_key IS NULL     THEN 'session_inconnue'
         ELSE 'note_invalide'         -- NULL/out-of-range/non numeric note
       END,
       matricule_clean, module_clean, annee_clean, semestre_clean,
       note, source_systeme
FROM notes_joined
WHERE matricule_clean = ''
   OR NOT has_departement
   OR etudiant_key IS NULL
   OR module_key IS NULL
   OR temps_key IS NULL
   OR session_key IS NULL
   OR note_num IS NULL
   OR note_num < 0
   OR note_num > 20;

-- ---------------------------------------------------------------------------
-- 2) dw.fact_resultat - resolved rows only, grain-safe.
--    Already-loaded grain rows are skipped by ON CONFLICT DO NOTHING and
--    reported as "already existing" (idempotent replay).
-- ---------------------------------------------------------------------------
DO $$
DECLARE
  v_inserted integer;
  v_resolved bigint;
BEGIN
  WITH notes_typed AS (
    SELECT b.*,
           btrim(coalesce(b.matricule, ''))            AS matricule_clean,
           btrim(lower(coalesce(b.departement, '')))   AS departement_norm,
           btrim(coalesce(b.code_module, ''))          AS module_clean,
           btrim(coalesce(b.annee_universitaire, ''))  AS annee_clean,
           btrim(coalesce(b.semestre, ''))             AS semestre_clean,
           INITCAP(btrim(coalesce(b.session, '')))     AS session_norm,
           CASE WHEN btrim(coalesce(b.note, ''))
                     ~ '^[0-9]+([.,][0-9]+)?$'
                THEN REPLACE(btrim(b.note), ',', '.')::NUMERIC END AS note_num,
           row_number() OVER (
             PARTITION BY btrim(coalesce(b.matricule, '')),
                           btrim(lower(coalesce(b.departement, ''))),
                           btrim(coalesce(b.code_module, '')),
                           btrim(coalesce(b.annee_universitaire, '')),
                           btrim(coalesce(b.semestre, '')),
                           INITCAP(btrim(coalesce(b.session, '')))
             ORDER BY b.date_extraction, b.source_systeme) AS rn
    FROM staging.v_notes_brut b
  ),
  notes_resolved AS (
    SELECT n.note_num, n.source_systeme,
           e.etudiant_key,
           m.departement_key,          -- the module's department (see header)
           m.module_key,
           m.coefficient,
           t.temps_key,
           s.session_key,
           ens.enseignant_key          -- responsible teacher, NULL if unknown
    FROM notes_typed n
    JOIN staging.departement_mapping mp
         ON mp.nom_normalise = n.departement_norm
    JOIN dw.dim_departement dd
         ON dd.code_departement = mp.code_departement
    JOIN dw.dim_etudiant e ON e.matricule = n.matricule_clean
    JOIN dw.dim_module m ON m.departement_key = dd.departement_key
                        AND m.code_module = n.module_clean
    JOIN dw.dim_temps t ON t.annee_universitaire = n.annee_clean
                       AND t.semestre = n.semestre_clean
    JOIN dw.dim_session s ON s.libelle_session = n.session_norm
    LEFT JOIN (
      -- The module's responsible teacher, from the DEDUPLICATED module
      -- staging rows (keep-first, same rule as 02), keyed by the module
      -- surrogate key.
      SELECT dd2.departement_key, mo2.module_clean AS code_module,
             btrim(mo2.code_enseignant) AS code_enseignant
      FROM (
        SELECT m0.*, btrim(coalesce(m0.code_module, '')) AS module_clean,
               row_number() OVER (
                 PARTITION BY btrim(lower(coalesce(m0.departement, ''))),
                               btrim(coalesce(m0.code_module, ''))
                 ORDER BY m0.date_extraction, m0.source_systeme) AS rn
        FROM staging.v_modules_brut m0) mo2
      JOIN staging.departement_mapping mp2
           ON mp2.nom_normalise = btrim(lower(coalesce(mo2.departement, '')))
      JOIN dw.dim_departement dd2
           ON dd2.code_departement = mp2.code_departement
      WHERE mo2.rn = 1 AND mo2.module_clean <> ''
    ) resp ON resp.departement_key = m.departement_key
          AND resp.code_module = m.code_module
    LEFT JOIN dw.dim_enseignant ens
         ON ens.code_enseignant = resp.code_enseignant
    WHERE n.rn = 1
      AND n.matricule_clean <> ''
      AND n.note_num BETWEEN 0 AND 20
  )
  SELECT count(*) INTO v_resolved FROM notes_resolved;

  WITH notes_typed AS (
    SELECT b.*,
           btrim(coalesce(b.matricule, ''))            AS matricule_clean,
           btrim(lower(coalesce(b.departement, '')))   AS departement_norm,
           btrim(coalesce(b.code_module, ''))          AS module_clean,
           btrim(coalesce(b.annee_universitaire, ''))  AS annee_clean,
           btrim(coalesce(b.semestre, ''))             AS semestre_clean,
           INITCAP(btrim(coalesce(b.session, '')))     AS session_norm,
           CASE WHEN btrim(coalesce(b.note, ''))
                     ~ '^[0-9]+([.,][0-9]+)?$'
                THEN REPLACE(btrim(b.note), ',', '.')::NUMERIC END AS note_num,
           row_number() OVER (
             PARTITION BY btrim(coalesce(b.matricule, '')),
                           btrim(lower(coalesce(b.departement, ''))),
                           btrim(coalesce(b.code_module, '')),
                           btrim(coalesce(b.annee_universitaire, '')),
                           btrim(coalesce(b.semestre, '')),
                           INITCAP(btrim(coalesce(b.session, '')))
             ORDER BY b.date_extraction, b.source_systeme) AS rn
    FROM staging.v_notes_brut b
  )
  INSERT INTO dw.fact_resultat (etudiant_key, departement_key, module_key,
                                enseignant_key, temps_key, session_key,
                                note_obtenue, note_max, coefficient, valide,
                                source_systeme)
  SELECT e.etudiant_key,
         m.departement_key,               -- the module's department (header)
         m.module_key,
         ens.enseignant_key,
         t.temps_key,
         s.session_key,
         n.note_num,
         20,                              -- TP default note_max
         m.coefficient,                   -- the module's coefficient
         n.note_num >= 10,                -- TP pass threshold (10/20)
         n.source_systeme
  FROM notes_typed n
  JOIN staging.departement_mapping mp
       ON mp.nom_normalise = n.departement_norm
  JOIN dw.dim_departement dd
       ON dd.code_departement = mp.code_departement
  JOIN dw.dim_etudiant e ON e.matricule = n.matricule_clean
  JOIN dw.dim_module m ON m.departement_key = dd.departement_key
                      AND m.code_module = n.module_clean
  JOIN dw.dim_temps t ON t.annee_universitaire = n.annee_clean
                     AND t.semestre = n.semestre_clean
  JOIN dw.dim_session s ON s.libelle_session = n.session_norm
  LEFT JOIN (
    SELECT dd2.departement_key, mo2.module_clean AS code_module,
           btrim(mo2.code_enseignant) AS code_enseignant
    FROM (
      SELECT m0.*, btrim(coalesce(m0.code_module, '')) AS module_clean,
             row_number() OVER (
               PARTITION BY btrim(lower(coalesce(m0.departement, ''))),
                               btrim(coalesce(m0.code_module, ''))
               ORDER BY m0.date_extraction, m0.source_systeme) AS rn
      FROM staging.v_modules_brut m0) mo2
    JOIN staging.departement_mapping mp2
         ON mp2.nom_normalise = btrim(lower(coalesce(mo2.departement, '')))
    JOIN dw.dim_departement dd2
         ON dd2.code_departement = mp2.code_departement
    WHERE mo2.rn = 1 AND mo2.module_clean <> ''
  ) resp ON resp.departement_key = m.departement_key
        AND resp.code_module = m.code_module
  LEFT JOIN dw.dim_enseignant ens
       ON ens.code_enseignant = resp.code_enseignant
  WHERE n.rn = 1
    AND n.matricule_clean <> ''
    AND n.note_num BETWEEN 0 AND 20
  ON CONFLICT (etudiant_key, module_key, temps_key, session_key) DO NOTHING;

  GET DIAGNOSTICS v_inserted = ROW_COUNT;
  RAISE NOTICE 'fact_resultat: % row(s) inserted, % already existing '
               '(idempotent replay)', v_inserted, v_resolved - v_inserted;
  RAISE NOTICE 'fact_resultat: % staging row(s) rejected, see '
               'staging.rejets_warehouse',
               (SELECT count(*) FROM staging.rejets_warehouse
                WHERE table_source = 'notes_brut');
END $$;

-- ---------------------------------------------------------------------------
-- 3) Rejections of staging.absences_brut (same principle):
--      matricule_manquant  - empty matricule in the staging row
--      etudiant_inconnu    - matricule has no dim_etudiant member
--      module_inconnu      - no module of the STUDENT's department with
--                            this code (the common absences file carries
--                            no department column, TP 2.6)
--      temps_inconnu       - (annee, semestre) has no dim_temps member
--      heures_invalidees   - hours empty / non numeric / negative /
--                            absence > prevues (TP CHECK, TP 7 test)
-- ---------------------------------------------------------------------------
WITH absences_typed AS (
  SELECT a.*,
         btrim(coalesce(a.matricule, ''))            AS matricule_clean,
         btrim(coalesce(a.code_module, ''))          AS module_clean,
         btrim(coalesce(a.annee_universitaire, ''))  AS annee_clean,
         btrim(coalesce(a.semestre, ''))             AS semestre_clean,
         CASE WHEN btrim(coalesce(a.heures_prevues, ''))
                   ~ '^[0-9]+([.,][0-9]+)?$'
              THEN REPLACE(btrim(a.heures_prevues), ',', '.')::NUMERIC END
             AS prevues_num,
         CASE WHEN btrim(coalesce(a.heures_absence, ''))
                   ~ '^[0-9]+([.,][0-9]+)?$'
              THEN REPLACE(btrim(a.heures_absence), ',', '.')::NUMERIC END
             AS absence_num
  FROM staging.absences_brut a
),
absences_joined AS (
  SELECT x.*,
         e.etudiant_key,
         e.departement_key AS etudiant_departement_key,
         m.module_key,
         t.temps_key
  FROM absences_typed x
  LEFT JOIN dw.dim_etudiant e ON e.matricule = x.matricule_clean
  LEFT JOIN dw.dim_module m ON m.departement_key = e.departement_key
                           AND m.code_module = x.module_clean
  LEFT JOIN dw.dim_temps t ON t.annee_universitaire = x.annee_clean
                          AND t.semestre = x.semestre_clean
)
INSERT INTO staging.rejets_warehouse (table_source, raison, matricule,
                                      code_module, annee_universitaire,
                                      semestre, valeur, source_systeme)
SELECT 'absences_brut',
       CASE
         WHEN matricule_clean = ''  THEN 'matricule_manquant'
         WHEN etudiant_key IS NULL  THEN 'etudiant_inconnu'
         WHEN module_key IS NULL    THEN 'module_inconnu'
         WHEN temps_key IS NULL     THEN 'temps_inconnu'
         ELSE 'heures_invalidees'
       END,
       matricule_clean, module_clean, annee_clean, semestre_clean,
       heures_absence || '/' || heures_prevues, source_systeme
FROM absences_joined
WHERE matricule_clean = ''
   OR etudiant_key IS NULL
   OR module_key IS NULL
   OR temps_key IS NULL
   OR prevues_num IS NULL OR prevues_num < 0
   OR absence_num IS NULL OR absence_num < 0
   OR absence_num > prevues_num;

-- ---------------------------------------------------------------------------
-- 4) dw.fact_absence - resolved rows only.
--    The department is the STUDENT's department: the common absences file
--    has no department of its own; a student-module department mismatch is
--    reported by 04_validate_warehouse.sql.
-- ---------------------------------------------------------------------------
DO $$
DECLARE
  v_inserted integer;
  v_resolved bigint;
BEGIN
  WITH absences_typed AS (
    SELECT a.*,
           btrim(coalesce(a.matricule, ''))            AS matricule_clean,
           btrim(coalesce(a.code_module, ''))          AS module_clean,
           btrim(coalesce(a.annee_universitaire, ''))  AS annee_clean,
           btrim(coalesce(a.semestre, ''))             AS semestre_clean,
           CASE WHEN btrim(coalesce(a.heures_prevues, ''))
                     ~ '^[0-9]+([.,][0-9]+)?$'
                THEN REPLACE(btrim(a.heures_prevues), ',', '.')::NUMERIC END
               AS prevues_num,
           CASE WHEN btrim(coalesce(a.heures_absence, ''))
                     ~ '^[0-9]+([.,][0-9]+)?$'
                THEN REPLACE(btrim(a.heures_absence), ',', '.')::NUMERIC END
               AS absence_num,
           row_number() OVER (
             PARTITION BY btrim(coalesce(a.matricule, '')),
                           btrim(coalesce(a.code_module, '')),
                           btrim(coalesce(a.annee_universitaire, '')),
                           btrim(coalesce(a.semestre, ''))
             ORDER BY a.date_extraction, a.source_systeme) AS rn
    FROM staging.absences_brut a
  ),
  absences_resolved AS (
    SELECT e.etudiant_key, e.departement_key AS etudiant_departement_key,
           m.module_key,
           t.temps_key, x.prevues_num, x.absence_num, x.source_systeme
    FROM absences_typed x
    JOIN dw.dim_etudiant e ON e.matricule = x.matricule_clean
    JOIN dw.dim_module m ON m.departement_key = e.departement_key
                        AND m.code_module = x.module_clean
    JOIN dw.dim_temps t ON t.annee_universitaire = x.annee_clean
                       AND t.semestre = x.semestre_clean
    WHERE x.rn = 1 AND x.matricule_clean <> ''
      AND x.prevues_num IS NOT NULL AND x.prevues_num >= 0
      AND x.absence_num IS NOT NULL AND x.absence_num >= 0
      AND x.absence_num <= x.prevues_num
  )
  SELECT count(*) INTO v_resolved FROM absences_resolved;

  WITH absences_typed AS (
    SELECT a.*,
           btrim(coalesce(a.matricule, ''))            AS matricule_clean,
           btrim(coalesce(a.code_module, ''))          AS module_clean,
           btrim(coalesce(a.annee_universitaire, ''))  AS annee_clean,
           btrim(coalesce(a.semestre, ''))             AS semestre_clean,
           CASE WHEN btrim(coalesce(a.heures_prevues, ''))
                     ~ '^[0-9]+([.,][0-9]+)?$'
                THEN REPLACE(btrim(a.heures_prevues), ',', '.')::NUMERIC END
               AS prevues_num,
           CASE WHEN btrim(coalesce(a.heures_absence, ''))
                     ~ '^[0-9]+([.,][0-9]+)?$'
                THEN REPLACE(btrim(a.heures_absence), ',', '.')::NUMERIC END
               AS absence_num,
           row_number() OVER (
             PARTITION BY btrim(coalesce(a.matricule, '')),
                           btrim(coalesce(a.code_module, '')),
                           btrim(coalesce(a.annee_universitaire, '')),
                           btrim(coalesce(a.semestre, ''))
             ORDER BY a.date_extraction, a.source_systeme) AS rn
    FROM staging.absences_brut a
  )
  INSERT INTO dw.fact_absence (etudiant_key, departement_key, module_key,
                               temps_key, heures_prevues, heures_absence,
                               source_systeme)
  SELECT e.etudiant_key,
         e.departement_key,               -- the student's department
         m.module_key,
         t.temps_key,
         x.prevues_num,
         x.absence_num,
         x.source_systeme
  FROM absences_typed x
  JOIN dw.dim_etudiant e ON e.matricule = x.matricule_clean
  JOIN dw.dim_module m ON m.departement_key = e.departement_key
                      AND m.code_module = x.module_clean
  JOIN dw.dim_temps t ON t.annee_universitaire = x.annee_clean
                     AND t.semestre = x.semestre_clean
  WHERE x.rn = 1 AND x.matricule_clean <> ''
    AND x.prevues_num IS NOT NULL AND x.prevues_num >= 0
    AND x.absence_num IS NOT NULL AND x.absence_num >= 0
    AND x.absence_num <= x.prevues_num
  ON CONFLICT (etudiant_key, module_key, temps_key) DO NOTHING;

  GET DIAGNOSTICS v_inserted = ROW_COUNT;
  RAISE NOTICE 'fact_absence: % row(s) inserted, % already existing '
               '(idempotent replay)', v_inserted, v_resolved - v_inserted;
  RAISE NOTICE 'fact_absence: % staging row(s) rejected, see '
               'staging.rejets_warehouse',
               (SELECT count(*) FROM staging.rejets_warehouse
                WHERE table_source = 'absences_brut');
END $$;

COMMIT;
