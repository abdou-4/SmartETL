// ---------------------------------------------------------------------------
// Source system: MongoDB "src_geniecivil" (Département Génie civil)
//
// Content taken VERBATIM from the TP document (TP 5, sections 2.4 and 2.5).
// Run with mongosh:
//
//   mongosh < mongodb_geniecivil.js
//
// The SmartETL flows read:
//   - collection "evaluations"          (two flows: student identity with a
//     projection, and evaluation/note fields with another projection);
//   - collection "enseignants_modules"  (teacher fields only - the nested
//     "modules" ARRAY cannot be flattened into one-row-per-module by the
//     existing SmartETL connectors/transforms; see the example README and
//     sql/99_optional_geniecivil_nested_modules.sql).
// ---------------------------------------------------------------------------

use src_geniecivil

db.evaluations.insertMany([
 {id_evaluation:301, matricule:"GC001", nom:"Bensaid",
  prenom:"Ilyes", departement:"Genie civil",
  code_module:"MEC01", annee_universitaire:"2024-2025",
  semestre:"S1", note:13.5, session:"Normale",
  date_naissance:"2003-03-17"},
 {id_evaluation:302, matricule:"GC002", nom:"Cherif",
  prenom:"Aya", departement:"Genie civil",
  code_module:"MEC01", annee_universitaire:"2024-2025",
  semestre:"S1", note:7.5, session:"Normale",
  date_naissance:"2002-12-05"}
])

db.enseignants_modules.insertMany([
  {
    code_enseignant: "ENSGC01",
    nom: "Brahimi",
    prenom: "Nabil",
    grade: "MCA",
    departement: "Genie civil",
    modules: [
      {
        code_module: "MEC01",
        libelle_module: "Mecanique des structures",
        semestre: "S1",
        coefficient: 3,
        credits: 5
      }
    ]
  },
  {
    code_enseignant: "ENSGC02",
    nom: "Tahar",
    prenom: "Lamia",
    grade: "MAA",
    departement: "Genie civil",
    modules: [
      {
        code_module: "MATGC01",
        libelle_module: "Materiaux de construction",
        semestre: "S1",
        coefficient: 2,
        credits: 4
      }
    ]
  }
])
