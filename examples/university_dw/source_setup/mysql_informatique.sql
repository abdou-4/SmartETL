-- ---------------------------------------------------------------------------
-- Source system: MySQL "src_informatique" (Département Informatique)
--
-- Content taken VERBATIM from the TP document (TP 5, sections 2.1 and 2.5).
-- Run this file with the mysql client, e.g.:
--
--   mysql -u <user> -p < mysql_informatique.sql
--
-- The SmartETL flows in examples/university_dw/university_dw.yaml read the
-- tables etudiants, notes, enseignants and modules from this database with
-- read-only SELECT queries (never SELECT *).
-- ---------------------------------------------------------------------------

CREATE DATABASE src_informatique;
USE src_informatique;

CREATE TABLE etudiants (
  matricule VARCHAR(20) PRIMARY KEY,
  nom VARCHAR(60),
  prenom VARCHAR(60),
  date_naissance DATE,
  departement VARCHAR(80)
);

CREATE TABLE notes (
  id_note INT PRIMARY KEY,
  matricule VARCHAR(20),
  code_module VARCHAR(20),
  annee_universitaire VARCHAR(9),
  semestre VARCHAR(5),
  note DECIMAL(5,2),
  session VARCHAR(20)
);

INSERT INTO etudiants VALUES
('INF001','Benali','Amine','2003-04-12','Informatique'),
('INF002','Mansouri','Lina','2002-11-03','Informatique'),
('INF003','Kaci','Yacine','2003-07-21','Informatique');

INSERT INTO notes VALUES
(1,'INF001','BD01','2024-2025','S1',14.50,'Normale'),
(2,'INF001','ALG01','2024-2025','S1',11.00,'Normale'),
(3,'INF002','BD01','2024-2025','S1',8.00,'Normale'),
(4,'INF003','BD01','2024-2025','S1',16.00,'Normale');

-- TP 2.5: enseignants and modules of the Informatique department
-- (the TP adds these tables to the same MySQL source system).
CREATE TABLE enseignants (
  code_enseignant VARCHAR(20) PRIMARY KEY,
  nom VARCHAR(60),
  prenom VARCHAR(60),
  grade VARCHAR(60),
  departement VARCHAR(80)
);

CREATE TABLE modules (
  code_module VARCHAR(20) PRIMARY KEY,
  libelle_module VARCHAR(120),
  semestre VARCHAR(5),
  coefficient DECIMAL(5,2),
  credits DECIMAL(5,2),
  code_enseignant VARCHAR(20)
);

INSERT INTO enseignants VALUES
('ENSINF01','Bouzid','Karim','MCA','Informatique'),
('ENSINF02','Saouli','Nadia','MAB','Informatique');

INSERT INTO modules VALUES
('BD01','Bases de données','S1',2,4,'ENSINF01'),
('ALG01','Algorithmique','S1',3,5,'ENSINF02');
