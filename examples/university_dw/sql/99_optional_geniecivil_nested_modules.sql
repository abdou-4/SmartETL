-- ===========================================================================
-- 99_optional_geniecivil_nested_modules.sql - OPTIONAL manual step
--
-- *** CLEARLY MARKED OPTIONAL - read the reason before running. ***
--
-- The MongoDB collection "enseignants_modules" (TP 2.5) stores each GC
-- teacher with a NESTED "modules" array. SmartETL reads MongoDB with a
-- find filter/projection and has no array-explode transformation, so it
-- can stage the TEACHER rows (flow "enseignants_geniecivil") but cannot
-- flatten the nested array into one row per module. This is a documented
-- engine limitation of this package, NOT a data problem.
--
-- This script stages the two GC module rows of the TP SAMPLE data (the
-- exact rows of TP 2.5, clearly fictional) so that the rest of the SQL
-- package can resolve the GC modules (MEC01, MATGC01) for dim_module and
-- for the GC evaluation facts. Skip this script only if you extract those
-- rows another way (e.g. a MongoDB export flattened before loading).
--
-- If you SKIP it: the GC modules stay unknown, the GC evaluation rows are
-- quarantined with reason 'module_inconnu' by 03_populate_facts.sql (no
-- silent loss), and 04_validate_warehouse.sql reports them.
--
-- Idempotent: a row is inserted only when the same
-- (departement, code_module) pair is not already staged; re-running adds
-- nothing. Never contains passwords or DSNs.
-- ===========================================================================

BEGIN;

-- The TP 2.5 sample rows, one row per module, in the exact
-- staging.modules_brut_geniecivil layout (the flow would produce these columns).
INSERT INTO staging.modules_brut_geniecivil
  (code_module, libelle_module, semestre, coefficient, credits,
   code_enseignant, departement, source_systeme)
SELECT v.code_module, v.libelle_module, v.semestre, v.coefficient,
       v.credits, v.code_enseignant, v.departement, v.source_systeme
FROM (VALUES
  ('MEC01',   'Mecanique des structures',  'S1', '3', '5', 'ENSGC01',
   'Genie civil', 'mongodb_genie_civil'),
  ('MATGC01', 'Materiaux de construction', 'S1', '2', '4', 'ENSGC02',
   'Genie civil', 'mongodb_genie_civil')
) AS v (code_module, libelle_module, semestre, coefficient, credits,
        code_enseignant, departement, source_systeme)
WHERE NOT EXISTS (
  SELECT 1 FROM staging.modules_brut_geniecivil m
  WHERE btrim(m.code_module) = v.code_module
    AND btrim(lower(m.departement)) = btrim(lower(v.departement)));

COMMIT;
