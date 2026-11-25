-- STG: cleaned layer. Same names as ODS, but real data types. Blank values are NULL.
-- The 14 dimensions are defined once in lib/dims.sql and shared with the DWH.
\connect jobpulse_stg

CREATE SCHEMA IF NOT EXISTS stg;

-- Cleaned copy of ods.obt_job. No key columns. experience_band is derived in STG.
CREATE TABLE stg.obt_job (
  title             TEXT,
  link              TEXT,
  company           TEXT,
  company_link      TEXT,
  location          TEXT,
  posted            TEXT,
  logo              TEXT,
  badges            TEXT,
  exp_level         TEXT,
  years_exp         TEXT,
  tags              TEXT,
  search_query      TEXT,
  scraped_at        TIMESTAMP,
  run_id            TEXT,
  posted_at         TIMESTAMP,
  expires_at        TIMESTAMP,
  vacancies         INT,
  applicants        INT,
  min_exp           INT,
  max_exp           INT,
  career_level      TEXT,
  education_level   TEXT,
  salary_hidden     BOOLEAN,
  salary_min        INT,
  salary_max        INT,
  salary_currency   TEXT,
  salary_period     TEXT,
  job_categories    TEXT,
  skills            TEXT,
  work_types        TEXT,
  workplace         TEXT,
  description       TEXT,
  responsibilities  TEXT,
  requirements      TEXT,
  requirements_list TEXT,
  experience_band   TEXT,
  CONSTRAINT uq_stg_obt_job_link UNIQUE (link)
);

-- Cleaned copy of ods.obt_university. No key columns.
CREATE TABLE stg.obt_university (
  university                          TEXT,
  faculty                             TEXT,
  program_id                          INT,
  program_code                        TEXT,
  program_name                        TEXT,
  curriculum_year                     INT,
  degree_level                        TEXT,
  duration_years                      SMALLINT,
  program_total_credit_hours          INT,
  program_total_credit_source         TEXT,
  program_compulsory_credits_computed INT,
  course_code                         TEXT,
  course_name                         TEXT,
  course_description                  TEXT,
  description_source                  TEXT,
  course_type                         TEXT,
  requirement_group                   TEXT,
  semester                            SMALLINT,
  year_level                          SMALLINT,
  credit_hours                        NUMERIC(3,1),
  credit_source                       TEXT,
  lecture_hours                       NUMERIC(3,1),
  lab_hours                           NUMERIC(3,1),
  prerequisite_text                   TEXT,
  prerequisite_code                   TEXT,
  prerequisite_source                 TEXT,
  code_prefix                         TEXT,
  source_file                         TEXT,
  source_page                         INT,
  notes                               TEXT,
  data_origin                         TEXT
);

CREATE TABLE stg.bridge_rules (
  rule_type  TEXT,
  rule_key   TEXT,
  rule_value TEXT,
  notes      TEXT
);

-- The 14 dimensions (keys are created here) and their Unknown rows.
\set sch stg
\i /docker-entrypoint-initdb.d/lib/dims.sql
\i /docker-entrypoint-initdb.d/lib/seed_unknown.sql

-- Helper tables. Not part of the model; they only turn free text into links.
CREATE TABLE stg.job_role (
  job_key  INT PRIMARY KEY,                -- key of stg.dim_job
  role_id  INT NOT NULL                    -- role_key = role_id
);
CREATE TABLE stg.job_skills (
  job_key        INT NOT NULL,
  skill_id       INT NOT NULL,
  match_strength NUMERIC(3,2) NOT NULL,
  PRIMARY KEY (job_key, skill_id)
);
CREATE TABLE stg.course_skills (
  university     TEXT NOT NULL,
  course_code    TEXT NOT NULL,
  skill_id       INT  NOT NULL,
  match_strength NUMERIC(3,2) NOT NULL,
  PRIMARY KEY (university, course_code, skill_id)
);
