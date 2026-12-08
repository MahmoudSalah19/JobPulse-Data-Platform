# JobPulse Data Catalog

> **What this is.** The inventory of every dataset in JobPulse: what it holds, where it comes from, how fresh it is, how far you can trust it, who owns it and how to get it.
> Use it to **find** the right dataset. Once you have found it, the [Data Dictionary](DATA_DICTIONARY.md) explains its columns.

| | |
|---|---|
| **Version** | 1.1 |
| **Figures as of** | last full run, build of 2026-12-07 (480 job ads). Job figures change with every load; university and vocabulary figures are fixed |
| **Maintainer** | JobPulse team (GitHub: [MahmoudSalah19](https://github.com/MahmoudSalah19/JobPulse-Data-Platform)) |
| **Related** | [Data Dictionary](DATA_DICTIONARY.md) · [README](../README.md) · Data flow (below) · dbt docs (`docs/dbt_docs/index.html`) |

---

## Contents
1. [At a glance](#1-at-a-glance)
2. [Find the right dataset](#2-find-the-right-dataset)
3. [How to read this catalog](#3-how-to-read-this-catalog)
4. [Dataset inventory](#4-dataset-inventory)
5. [Lineage](#5-lineage)
6. [Refresh and freshness](#6-refresh-and-freshness)
7. [Data quality](#7-data-quality)
8. [Access and security](#8-access-and-security)
9. [Ownership and support](#9-ownership-and-support)
10. [Known limits and caveats](#10-known-limits-and-caveats)
11. [FAQ](#11-faq)
12. [Glossary](#12-glossary)
13. [Maintaining this catalog](#13-maintaining-this-catalog)

---

## 1. At a glance

**Purpose.** JobPulse compares what Egyptian computer-science programs *teach* with what the Egyptian job market (Wuzzuf) *asks for*, and shows the gap skill by skill.

| Measure | Value |
|---|---|
| Job ads | 480 · *last run, changes with every load* |
| Universities / programs | 16 universities (4 real, 12 synthetic) / 54 programs (13 real) · *fixed* |
| Course placements | 3,041 (778 from real curricula) · *fixed* |
| Skills / roles in the vocabulary | 286 / 41 · *fixed* |
| Skill-gap rows | 29,459 · *last run, changes with every load* |
| Datasets in this catalog | 66 (7 source files, 2 Kafka topics, 7 ODS/ops tables, 21 STG tables, 20 DWH tables, 8 marts, plus the live source) |
| Platform | PostgreSQL 16, Spark 3.5, Airflow 2.10, dbt, Kafka, Power BI |

**Layers** (medallion): Sources → **Bronze** (ODS, raw text) → **Silver** (STG, clean and typed) → **Gold** (DWH, star schema) → **Marts** (dbt views for dashboards).

---

## 2. Find the right dataset

### 2.1 By question

| I want to know… | Use this dataset | Trust |
|---|---|---|
| Which jobs exist, where, what they pay, which employers | [`mart.mart_job_postings`](#m-02-martmart_job_postings) | Certified |
| How big a role is, how competitive, what it pays | [`mart.mart_role_demand`](#m-03-martmart_role_demand) | Certified |
| Which skills a role needs | [`mart.mart_skill_demand`](#m-04-martmart_skill_demand) | Certified |
| Which courses a program has | [`mart.mart_course_catalog`](#m-01-martmart_course_catalog) | Certified |
| Which skills a program teaches | [`mart.mart_program_skill_coverage`](#m-05-martmart_program_skill_coverage) | Certified |
| Which roles a program prepares students for | [`mart.mart_program_role_fit`](#m-06-martmart_program_role_fit) | Certified |
| **What a program is missing for a role** | [`mart.mart_skill_gap`](#m-07-martmart_skill_gap) | Certified |
| Compare programs or universities in one line each | [`mart.mart_program_summary`](#m-08-martmart_program_summary) | Certified |
| A column that no mart exposes | the matching table in [`dwh`](#43-gold--dwh-star-schema) | Certified / Standard |
| Why a number looks wrong, or whether the data is fresh | [Refresh](#6-refresh-and-freshness) and [Quality](#7-data-quality) | |

### 2.2 By reader

| You are… | Start here |
|---|---|
| **Student or professor** exploring the results | The Power BI report (reads the marts), then [`mart_skill_gap`](#m-07-martmart_skill_gap) and [`mart_program_summary`](#m-08-martmart_program_summary) |
| **Analyst / BI developer** | The 8 marts in schema `mart`; read [How to read](#3-how-to-read-this-catalog) and the [caveats](#10-known-limits-and-caveats) first |
| **Data engineer** | [Lineage](#5-lineage), [Refresh](#6-refresh-and-freshness), the ODS/STG/DWH sections, and the [README](../README.md) |
| **Researcher** who wants the raw data | The [source files](#41-sources) and [Bronze (ODS)](#42-bronze-and-silver) |

---

## 3. How to read this catalog

**Trust levels** tell you how far to rely on a dataset:

| Level | Meaning | Applies to |
|---|---|---|
| **Certified** | The dataset is documented, covered by automated tests and reconciled with the layer before it. This certifies the **data quality**, not that every analytical result is equally reliable (see the note below). | Marts and DWH facts |
| **Standard** | Documented and structurally tested (keys, Unknown row, no NULL text). | DWH dimensions |
| **Internal** | Technical working data. Tested, but meant for the pipeline, not for reports. | ODS, STG, `ops`, Kafka topics |
| **Source** | Input as received. Not changed by us. | CSV files and the Wuzzuf site |

**Fields used in the entries**

| Field | Meaning |
|---|---|
| **Grain** | What one row represents |
| **Rows** | Rows, tagged *fixed* or *last run* (see section 3); dimensions are counted without their `Unknown` row |
| **Built from / Feeds** | Direct upstream and downstream datasets |
| **Refresh** | When and by which DAG the dataset changes |
| **Quality** | Automated checks that protect it |

> **Quality is not the same as analytical confidence.** *Certified* means the data is complete, typed, consistent and reproducible. It does **not** mean every number in it is equally certain. For example, a role with few jobs (`low_sample`), a program-role fit taken from `manual_prior` instead of data, a skill detected from a generic description, or any statement about a `synthetic` university carry less analytical confidence even though the table passed every test. Use the flags `low_sample`, `fit_source`, `match_strength` and `data_origin` to judge a result.

**Static and changing numbers.** Row counts are tagged:
- *fixed*: the data does not change between runs (universities, courses, the skill and role vocabularies, and tables derived only from them). The number is a stable fact.
- *last run, changes with every load*: job-related data grows with every scrape or incremental load. The number is the result of the last full run (build of 2026-12-07) and is **only an example of size**. Get the live value with the queries in [section 6](#6-refresh-and-freshness).

**Conventions that apply everywhere**
- Missing **text** is `Not stated`; missing **numbers and dates** stay `NULL`; an unresolved **dimension member** is the `Unknown` row (key `-1`). Details: [Dictionary §2](DATA_DICTIONARY.md#2-read-this-first-conventions).
- Program-related data carries `data_origin`: **`real`** (published study plan) or **`synthetic`** (generated). Filter on `real` before drawing conclusions about one university.
- `mart_skill_gap` keeps one snapshot per scraping day: always filter `is_latest_snapshot`.

---

## 4. Dataset inventory

### 4.1 Sources

| ID | Dataset | Rows × cols | What it is | Producer | Refresh | Used by |
|---|---|---|---|---|---|---|
| S-01 | `data/jobs_one_big_table.csv` | 480 × 35 · *last run, grows with every scrape* | All scraped Wuzzuf job ads, one row per ad (the *one-big-table* format) | Scraper (`scraper/wuzzuf_final.py`) | Grows with every scraper run | `initial_load` |
| S-02 | `data/jobs_latest.csv` | 4 × 35 · *last run, overwritten every run* | Only the ads of the **last** scraper run | Scraper | Overwritten every run | `incremental_load` |
| S-03 | `data/jobs/jobs_<run_id>.csv` | varies | One file per scraper run (`run_id` = `YYYYMMDD-HHMMSS`, Africa/Cairo) | Scraper | One new file per run | Audit trail |
| S-04 | `data/universities_one_big_table.csv` | 3,071 × 31 · *fixed* | Study plans: one row per course in a program's plan | Collected from published plans, plus synthetic plans | Static (changes only when plans are re-collected) | `initial_load` |
| S-05 | `data/bridge_skills.csv` | 290 × 9 · *fixed* | The skill vocabulary with aliases (286 distinct skills after cleaning) | Maintained by the team | Static | `initial_load` |
| S-06 | `data/bridge_roles.csv` | 43 × 4 · *fixed* | The role list with title keywords (41 roles after cleaning) | Maintained by the team | Static | `initial_load` |
| S-07 | `data/bridge_rules.csv` | 114 × 4 · *fixed* | Matching parameters and rules (111 after cleaning) | Maintained by the team | Static | `initial_load` |
| S-08 | `wuzzuf.net` (public job pages) | n/a | The live origin of every job ad | Wuzzuf (external) | Continuous | Scraper |

> The three `bridge_*` files are the vocabulary that links the two worlds (jobs and courses). Change them to change how skills and roles are recognised, then rebuild with `initial_load`.

### 4.2 Bronze and Silver

#### Streaming (Kafka) · Internal

| ID | Dataset | What it is | Written by → read by |
|---|---|---|---|
| K-01 | topic `jobpulse.jobs.raw` (3 partitions) | Every scraped job, as JSON, in transit | `stream-api` → `stream-ingest` |
| K-02 | topic `jobpulse.jobs.dlq` (1 partition) | Dead letters: jobs the stream could not process, kept for inspection | `stream-ingest` → people (Kafka UI) |

#### Bronze · ODS (`jobpulse_ods`, schema `ods`) · Internal
Raw text exactly as received. Nothing is converted or removed, so ODS is the safe copy to rebuild from.

| ID | Dataset | Rows | Grain | Built from | Feeds |
|---|---|---|---|---|---|
| O-01 | `ods.obt_job` | = rows of S-01 · *changes with every load* | One job ad (`link` is unique) | S-01, S-02, Kafka | `stg.obt_job` |
| O-02 | `ods.obt_university` | = rows of S-04 | One course in a plan | S-04 | `stg.obt_university` |
| O-03 | `ods.skill` | = rows of S-05 | One skill | S-05 | `stg.dim_skill` |
| O-04 | `ods.role` | = rows of S-06 | One role | S-06 | `stg.dim_role` |
| O-05 | `ods.bridge_rules` | = rows of S-07 | One rule | S-07 | `stg.bridge_rules` |
| P-01 | `ops.watermark` | 2 · *fixed* | One per (pipeline, layer): how far each step has got (`ods_to_stg`, `stg_to_dwh`) | Pipeline | Incremental loads |
| P-02 | `ops.pipeline_run` | grows | One row per task run (status, rows in/out, message) | Pipeline | Monitoring |

> `check_ods_rows_count_match` stops the DAG if a landing file and its ODS table differ in row count.

#### Silver · STG (`jobpulse_stg`, schema `stg`) · Internal
Cleaned and typed. Names are in Title Case, numbers are numbers, dates are dates, duplicates and rows without a key are removed, and missing text is `Not stated`.

| ID | Dataset | Rows | Grain | Built from | Feeds |
|
| T-01 | `stg.obt_job` | 480 · *last run, changes with every load* | One job ad, cleaned (36 columns) | ods.obt_job | DWH job facts and dimensions |
| T-02 | `stg.obt_university` | 3,041 · *fixed* | One course in a plan, cleaned (30 exact duplicates of the file were removed) | ods.obt_university | DWH curriculum facts and dimensions |
| T-03 | `stg.dim_skill` | 287 · *fixed* | One skill (plus the Unknown row) | ods.skill | dwh.dim_skill, matching |
| T-04 | `stg.dim_role` | 42 · *fixed* | One role (plus the Unknown row) | ods.role | dwh.dim_role, matching |
| T-05 | `stg.bridge_rules` | 111 · *fixed* | One rule | ods.bridge_rules | Matching, `fact_program_role`, loading |
| T-06 | `stg.dim_job` | 480 · *last run, changes with every load* | One distinct job text (title, link, description…) | stg.obt_job | dwh.dim_job, matching |
| T-07 | `stg.dim_company` | 263 · *last run, changes with every load* | One company | stg.obt_job | dwh.dim_company |
| T-08 | `stg.dim_location` | 49 · *last run, changes with every load* | One location string | stg.obt_job | dwh.dim_location |
| T-09 | `stg.dim_date` | 141 · *last run, changes with every load* | One calendar day that appears in the jobs | stg.obt_job | dwh.dim_date |
| T-10 | `stg.dim_salary_terms` | 8 · *last run, changes with every load* | One (hidden?, currency, period) combination | stg.obt_job | dwh.dim_salary_terms |
| T-11 | `stg.dim_applicant_level` | 112 · *last run, changes with every load* | One (education, experience level, band) combination | stg.obt_job | dwh.dim_applicant_level |
| T-12 | `stg.dim_work` | 17 · *last run, changes with every load* | One (work type, workplace) combination | stg.obt_job | dwh.dim_work |
| T-13 | `stg.dim_university` | 16 · *fixed* | One university | stg.obt_university | dwh.dim_university |
| T-14 | `stg.dim_faculty` | 3 · *fixed* | One faculty (+ degree level, duration) | stg.obt_university | dwh.dim_faculty |
| T-15 | `stg.dim_program` | 54 · *fixed* | One program | stg.obt_university | dwh.dim_program |
| T-16 | `stg.dim_course` | 1,605 · *fixed* | One distinct course (code, name, description…) | stg.obt_university | dwh.dim_course, matching |
| T-17 | `stg.dim_term` | 17 · *fixed* | One (year, semester) pair | stg.obt_university | dwh.dim_term |
| T-18 | `stg.job_role` | 467 · *last run, changes with every load* | One job with its role (jobs whose title matches no role are absent) | stg.dim_job + stg.dim_role (title keywords) | `dwh.fact_job_post` |
| T-19 | `stg.job_skills` | 6,237 · *last run, changes with every load* | One (job, skill) with `match_strength` | stg.dim_job + stg.dim_skill + stg.bridge_rules | `dwh.fact_job_skill` |
| T-20 | `stg.course_skills` | 3,298 · *fixed* | One (university, course code, skill) with `match_strength`. One row per course of a university, even when the course appears in several programs | stg.obt_university + stg.dim_skill + stg.bridge_rules | `dwh.fact_course_skill` |
| T-21 | `stg.load_audit` | one per STG table | One row per STG table: rows in ODS, removed (no key / duplicate), rows in STG | STG load jobs | `check_stg_rows_count_match`, dbt test |

> STG dimensions have no surrogate keys; the DWH creates them. `stg.job_role`, `stg.job_skills` and `stg.course_skills` are the **matching helper tables**: text is matched against the skill and role vocabularies by whole words and aliases (see the README).

### 4.3 Gold · DWH (`jobpulse_dwh`, schema `dwh`) — star schema

#### Dimensions · Standard
Every dimension has an `Unknown` row (key `-1`), has no NULL text, and is referenced by foreign keys.

| ID | Dataset | Rows | One row is… | Built from | Used by facts | Details |
|---|---|---|---|---|---|---|
| D-01 | `dwh.dim_job` | 480 · *last run, changes with every load* | a job ad (title, link, description…) | stg.dim_job | fact_job_post, fact_job_skill | [dictionary](DATA_DICTIONARY.md#dwhdim_job) |
| D-02 | `dwh.dim_company` | 263 · *last run, changes with every load* | a company | stg.dim_company | fact_job_post | [dictionary](DATA_DICTIONARY.md#dwhdim_company) |
| D-03 | `dwh.dim_location` | 49 · *last run, changes with every load* | a location | stg.dim_location | fact_job_post | [dictionary](DATA_DICTIONARY.md#dwhdim_location) |
| D-04 | `dwh.dim_applicant_level` | 112 · *last run, changes with every load* | an education / experience profile | stg.dim_applicant_level | fact_job_post | [dictionary](DATA_DICTIONARY.md#dwhdim_applicant_level) |
| D-05 | `dwh.dim_salary_terms` | 8 · *last run, changes with every load* | a salary currency and period | stg.dim_salary_terms | fact_job_post | [dictionary](DATA_DICTIONARY.md#dwhdim_salary_terms) |
| D-06 | `dwh.dim_work` | 17 · *last run, changes with every load* | a work type and workplace | stg.dim_work | fact_job_post | [dictionary](DATA_DICTIONARY.md#dwhdim_work) |
| D-07 | `dwh.dim_date` | 141 · *last run, changes with every load* | a calendar day (`YYYYMMDD` key) | stg.dim_date | fact_job_post, fact_skill_gap | [dictionary](DATA_DICTIONARY.md#dwhdim_date) |
| D-08 | `dwh.dim_university` | 16 · *fixed* | a university (`real` or `synthetic`) | stg.dim_university | fact_program_course | [dictionary](DATA_DICTIONARY.md#dwhdim_university) |
| D-09 | `dwh.dim_faculty` | 3 · *fixed* | a faculty | stg.dim_faculty | fact_program_course | [dictionary](DATA_DICTIONARY.md#dwhdim_faculty) |
| D-10 | `dwh.dim_program` | 54 · *fixed* | a program (key = program id, 1-54) | stg.dim_program | fact_program_course, fact_program_role, fact_skill_gap | [dictionary](DATA_DICTIONARY.md#dwhdim_program) |
| D-11 | `dwh.dim_course` | 1,605 · *fixed* | a course | stg.dim_course | fact_program_course, fact_course_skill | [dictionary](DATA_DICTIONARY.md#dwhdim_course) |
| D-12 | `dwh.dim_term` | 17 · *fixed* | a study year and semester | stg.dim_term | fact_program_course | [dictionary](DATA_DICTIONARY.md#dwhdim_term) |
| D-13 | `dwh.dim_skill` | 286 · *fixed* | a skill (key = skill id, 1-286) | stg.dim_skill | fact_job_skill, fact_course_skill, fact_skill_gap | [dictionary](DATA_DICTIONARY.md#dwhdim_skill) |
| D-14 | `dwh.dim_role` | 41 · *fixed* | a role (key = role id, 1-41) | stg.dim_role | fact_job_post, fact_program_role, fact_skill_gap | [dictionary](DATA_DICTIONARY.md#dwhdim_role) |

#### Facts · Certified

##### F-01 · `dwh.fact_job_post`

The job-posting facts: every ad with its vacancies, applicants, experience range and salary, and keys to all descriptions.

| | |
|---|---|
| **Grain** | One job ad |
| **Rows** | 480 · *last run, changes with every load* |
| **Built from** | `stg.obt_job` joined to the DWH dimensions + `stg.job_role` |
| **Feeds** | `fact_job_skill` (by job), `fact_program_role`, `fact_skill_gap`, `mart_job_postings` |
| **Refresh** | `initial_load` rebuilds it; `incremental_load` and the stream add only new jobs (a job is stored once) |
| **Quality** | `job_key` unique and not null; all foreign keys enforced; row count reconciled with STG after every load |
| **Watch out** | Salary is NULL for most ads (hidden by employers); some ads have `role_key = -1` (no role matched). Count them with the queries in section 6 |
| **Columns** | [dictionary](DATA_DICTIONARY.md#dwhfact_job_post) |

##### F-02 · `dwh.fact_job_skill`

Which skills each job ad asks for, with a confidence score.

| | |
|---|---|
| **Grain** | One (job, skill) |
| **Rows** | 6,237 · *last run, changes with every load* |
| **Built from** | `stg.job_skills` + `dim_job` + `dim_skill` |
| **Feeds** | `fact_program_role`, `fact_skill_gap`, `mart_skill_demand` |
| **Refresh** | Same as F-01 |
| **Quality** | `match_strength` not null and between 0.50 and 1.00; foreign keys; row count reconciled |
| **Watch out** | `match_strength` is a text-matching confidence (1.0 = in title or listed skills, 0.8 = in requirements or description, 0.6 = weak) |
| **Columns** | [dictionary](DATA_DICTIONARY.md#dwhfact_job_skill) |

##### F-03 · `dwh.fact_program_course`

The curriculum: which course is taught in which program, year and semester, with its type and hours.

| | |
|---|---|
| **Grain** | One course placement in a program's plan |
| **Rows** | 3,041 · *fixed* |
| **Built from** | `stg.obt_university` joined to the DWH dimensions |
| **Feeds** | `fact_program_role`, `fact_skill_gap`, `mart_course_catalog` |
| **Refresh** | `initial_load` only (the universities do not change in the incremental DAGs) |
| **Quality** | `course_type` is `compulsory`, `elective` or `project`; foreign keys; row count reconciled |
| **Watch out** | 12 of 16 universities are **synthetic**; 405 rows have no semester in the source |
| **Columns** | [dictionary](DATA_DICTIONARY.md#dwhfact_program_course) |

##### F-04 · `dwh.fact_course_skill`

Which skills each course teaches, with a confidence score.

| | |
|---|---|
| **Grain** | One (course, skill) |
| **Rows** | 3,296 · *fixed* |
| **Built from** | `stg.course_skills` + `dim_course` + `dim_skill` |
| **Feeds** | `fact_program_role`, `fact_skill_gap`, `mart_program_skill_coverage` |
| **Refresh** | `initial_load` only |
| **Quality** | `match_strength` not null and between 0.30 and 1.00; foreign keys; not empty; STG test `stg_one_text_per_course` |
| **Watch out** | Its row count is **not** equal to `stg.course_skills`: the DWH links skills to the course *text*, so the same course taught at two universities with identical text shares one `dim_course` row and its skills are stored once. Confidence is lower when the description was borrowed or generated |
| **Columns** | [dictionary](DATA_DICTIONARY.md#dwhfact_course_skill) |

##### F-05 · `dwh.fact_program_role`

How well each program prepares students for each role.

| | |
|---|---|
| **Grain** | One (program, role): 54 programs × 41 roles |
| **Rows** | 2,214 · *fixed* |
| **Built from** | `fact_job_post`, `fact_job_skill`, `fact_program_course`, `fact_course_skill`, `dim_skill`, `dim_program`, `dim_role` + `stg.bridge_rules` (prior) |
| **Feeds** | `fact_skill_gap`, `mart_program_role_fit` |
| **Refresh** | Rebuilt after every load (`initial_load`, `incremental_load`, stream batches) |
| **Quality** | `relevance` ∈ primary / secondary / weak / unknown; `fit_source` ∈ data / manual_prior; row count reconciled with the mart |
| **Watch out** | Roles with fewer than 8 jobs have no computed fit (`fit_source = manual_prior`); the number of *primary* and *secondary* pairs changes with every load |
| **Columns** | [dictionary](DATA_DICTIONARY.md#dwhfact_program_role) |

##### F-06 · `dwh.fact_skill_gap`

The core analytical table: for a program and a role, what the market asks versus what the program teaches, skill by skill.

| | |
|---|---|
| **Grain** | One (program, role, skill, snapshot day); only primary and secondary pairs |
| **Rows** | 29,459 · *last run, changes with every load* |
| **Built from** | `fact_program_role`, `fact_job_post`, `fact_job_skill`, `fact_program_course`, `fact_course_skill` |
| **Feeds** | `mart_skill_gap`, `mart_program_summary` |
| **Refresh** | A **new snapshot** per scraping day; older snapshots stay; a rerun on the same day overwrites that day |
| **Quality** | `gap_status` ∈ gap / partial / covered; `gap_score = demand_pct × (1 − coverage_weight)` re-checked by a test; not empty |
| **Watch out** | Always filter the latest snapshot; ignore `low_sample` rows when drawing conclusions |
| **Columns** | [dictionary](DATA_DICTIONARY.md#dwhfact_skill_gap) |

### 4.4 Marts (`jobpulse_dwh`, schema `mart`) · Certified
Views built by dbt on top of the DWH: names instead of keys, one flat table per question, no joins needed. **This is the layer for reports and Power BI.** They always show the current DWH; `dbt_run_mart` recreates them after every load.

##### M-01 · `mart.mart_course_catalog`

Every course of every program with its university, term, type, hours and how many skills it teaches.

| | |
|---|---|
| **Grain** | One course placement (same grain as F-03) |
| **Rows** | 3,041 · *fixed* |
| **Built from** | `fact_program_course` + `dim_*` + `fact_course_skill` |
| **Feeds** | Power BI, analysts |
| **Refresh** | Always current |
| **Quality** | Unique and not null id; `course_type` accepted values; row count equals the fact |
| **Watch out** | `data_origin` / `is_synthetic` separate real from synthetic plans |
| **Columns** | [dictionary](DATA_DICTIONARY.md#martmart_course_catalog) |

Sample query:

```sql
select year_level, semester, course_code, course_name, course_type, skills_count
from mart.mart_course_catalog
where university = 'Ain Shams University' and program_code = 'CS'
order by year_level, semester limit 10;
```

##### M-02 · `mart.mart_job_postings`

Every job ad with role, company, place, work mode, experience, salary and dates.

| | |
|---|---|
| **Grain** | One job ad (same grain as F-01) |
| **Rows** | 480 · *last run, changes with every load* |
| **Built from** | `fact_job_post` + `dim_*` + `fact_job_skill` |
| **Feeds** | Power BI, analysts |
| **Refresh** | Always current |
| **Quality** | Unique and not null `job_post_id`, `job_key`; title not null; row count equals the fact |
| **Watch out** | `has_role = FALSE` for jobs with no matched role; salary columns are mostly empty; mixing currencies breaks averages |
| **Columns** | [dictionary](DATA_DICTIONARY.md#martmart_job_postings) |

Sample query:

```sql
select title, company, region, work_types, applicants
from mart.mart_job_postings
where role_name = 'Data Engineer'
order by posted_date desc limit 10;
```

##### M-03 · `mart.mart_role_demand`

Market size per role: jobs, share of the market, competition and pay.

| | |
|---|---|
| **Grain** | One role |
| **Rows** | 41 · *fixed* |
| **Built from** | `fact_job_post` + `dim_role` |
| **Feeds** | Power BI, analysts |
| **Refresh** | Always current |
| **Quality** | Unique and not null `role_key`; role name not null |
| **Watch out** | `low_sample` roles (< 8 jobs) have unstable averages; `avg_salary_*` mixes currencies |
| **Columns** | [dictionary](DATA_DICTIONARY.md#martmart_role_demand) |

Sample query:

```sql
select role_name, jobs, share_of_all_jobs_pct, avg_applicants
from mart.mart_role_demand
where not low_sample
order by jobs desc limit 10;
```

##### M-04 · `mart.mart_skill_demand`

Which skills the market asks for, per role.

| | |
|---|---|
| **Grain** | One (role, skill) with at least one job |
| **Rows** | 1,711 · *last run, changes with every load* |
| **Built from** | `fact_job_skill` + `fact_job_post` + `dim_skill` + `dim_role` |
| **Feeds** | Power BI, analysts |
| **Refresh** | Always current |
| **Quality** | Role, skill and `demand_pct` not null |
| **Watch out** | Filter `not is_soft` for technical analysis |
| **Columns** | [dictionary](DATA_DICTIONARY.md#martmart_skill_demand) |

Sample query:

```sql
select skill_name, jobs_requesting, demand_pct
from mart.mart_skill_demand
where role_name = 'Data Engineer' and not is_soft
order by demand_pct desc limit 10;
```

##### M-05 · `mart.mart_program_skill_coverage`

What each program teaches, per skill (the university side of the gap).

| | |
|---|---|
| **Grain** | One (program, skill taught by at least one course) |
| **Rows** | 3,734 · *fixed* |
| **Built from** | `fact_course_skill` + `fact_program_course` + `dim_*` |
| **Feeds** | Power BI, analysts |
| **Refresh** | Always current |
| **Quality** | Program, skill and `coverage_weight` not null |
| **Watch out** | `coverage_weight` ≥ 0.6 counts as covered |
| **Columns** | [dictionary](DATA_DICTIONARY.md#martmart_program_skill_coverage) |

Sample query:

```sql
select skill_name, coverage_weight, course_count
from mart.mart_program_skill_coverage
where university = 'Ain Shams University' and program_code = 'CS' and not is_soft
order by coverage_weight desc limit 10;
```

##### M-06 · `mart.mart_program_role_fit`

Which roles each program fits best.

| | |
|---|---|
| **Grain** | One (program, role) |
| **Rows** | 2,214 · *fixed* |
| **Built from** | `fact_program_role` + `dim_*` |
| **Feeds** | Power BI, analysts |
| **Refresh** | Always current |
| **Quality** | Unique and not null key; `relevance` accepted values; row count equals the fact |
| **Watch out** | Fit columns are NULL when `fit_source = manual_prior` |
| **Columns** | [dictionary](DATA_DICTIONARY.md#martmart_program_role_fit) |

Sample query:

```sql
select role_name, data_fit, relevance
from mart.mart_program_role_fit
where university = 'Ain Shams University' and program_code = 'CS'
order by data_fit desc nulls last limit 10;
```

##### M-07 · `mart.mart_skill_gap`

**The main table of the dashboard:** what the market asks, what is taught, and how large the gap is, ranked.

| | |
|---|---|
| **Grain** | One (snapshot day, program, role, skill) |
| **Rows** | 29,459 · *last run, changes with every load* |
| **Built from** | `fact_skill_gap` + `dim_*` |
| **Feeds** | Power BI, `mart_program_summary` |
| **Refresh** | Always current; one snapshot per scraping day |
| **Quality** | Unique and not null key; `is_latest_snapshot` not null; `gap_status` and `role_relevance` accepted values; ranges and the gap formula re-checked; row count equals the fact |
| **Watch out** | Filter `is_latest_snapshot = TRUE`; filter `data_origin = 'real'` for statements about a university |
| **Columns** | [dictionary](DATA_DICTIONARY.md#martmart_skill_gap) |

Sample query:

```sql
select skill_name, demand_pct, coverage_weight, gap_score, gap_status
from mart.mart_skill_gap
where is_latest_snapshot and not is_soft
  and university = 'Ain Shams University' and program_code = 'CS' and role_name = 'Machine Learning / AI Engineer'
order by gap_score desc limit 10;
```

##### M-08 · `mart.mart_program_summary`

A one-line profile of each program: size, skills covered, roles it fits and how large its gaps are.

| | |
|---|---|
| **Grain** | One program |
| **Rows** | 54 · *fixed* |
| **Built from** | `dim_program` + `fact_program_course` + `mart_program_skill_coverage` + `fact_program_role` + `fact_skill_gap` |
| **Feeds** | Power BI (university comparison) |
| **Refresh** | Always current |
| **Quality** | Unique and not null `program_key`; university not null; row count equals the number of programs |
| **Watch out** | `gap_skills` and `avg_gap_score` use only technical skills of the latest snapshot |
| **Columns** | [dictionary](DATA_DICTIONARY.md#martmart_program_summary) |

Sample query:

```sql
select university, program_name, courses, skills_covered, primary_roles, gap_skills, avg_gap_score
from mart.mart_program_summary
where data_origin = 'real'
order by avg_gap_score desc limit 10;
```

Helper view `mart.int_program` (one row per program with its university and faculty) is used by the marts and is not meant for reports.

---

## 5. Lineage

![Data flow](dataflow.png)

**The path of one fact of the gap, in words**

1. **Jobs:** Wuzzuf → scraper → `jobs_*.csv` (or Kafka) → `ods.obt_job` → `stg.obt_job` → `stg.dim_job` → `stg.job_role`, `stg.job_skills` → `dwh.fact_job_post`, `dwh.fact_job_skill`.
2. **Curricula:** `universities_one_big_table.csv` → `ods.obt_university` → `stg.obt_university` → `stg.course_skills` → `dwh.fact_program_course`, `dwh.fact_course_skill`.
3. **Vocabulary:** `bridge_*.csv` → `ods.skill`, `ods.role`, `ods.bridge_rules` → `stg.dim_skill`, `stg.dim_role`, `stg.bridge_rules` → used by the matching and by the DWH dimensions.
4. **Analysis:** the four facts above → `fact_program_role` → `fact_skill_gap` → `mart_skill_gap`, `mart_program_summary` → Power BI.

dbt also draws this graph for every mart and source: open `docs/dbt_docs/index.html` and click **Lineage**.

---

## 6. Refresh and freshness

All three DAGs are **started by hand** (`schedule=None`). Nothing changes until someone runs one.

| DAG | Use it to… | What changes |
|---|---|---|
| `initial_load` | Build everything from the files in `data/` (also to rebuild) | ODS, STG, DWH and marts are emptied and rebuilt; the two watermarks are set at the end |
| `incremental_load` | Add the jobs of `jobs_latest.csv` | New rows only: ODS → STG → DWH → marts; a new gap snapshot |
| `scrape_and_stream` | Run the scraper and stream every new job live | Same as above, job by job, then marts are rebuilt once at the end |

The batch DAGs need the stream stopped, and `scrape_and_stream` needs it running; each DAG checks this first.

**Three different questions, three different answers**

| Question | Batch (`initial_load`, `incremental_load`) | Streaming (`scrape_and_stream`) |
|---|---|---|
| Who starts it? | A person triggers the DAG | A person triggers the DAG; the stream service itself runs all the time |
| When is a job processed? | In one batch, after the whole file is read | Job by job, as soon as the scraper publishes it to Kafka |
| When do the analysis facts (`fact_program_role`, `fact_skill_gap`) update? | Once, at the end of the load | After every batch of jobs the stream writes |
| When do the marts show new data? | Marts are views: they show the DWH as soon as it changes. `dbt_run_mart` only re-creates the view definitions, once at the end of the DAG | Same |

**How to check freshness** (run in `jobpulse_dwh` unless noted)

```sql
-- the day the newest job was collected
select max(d.full_date) from dwh.fact_job_post f join dwh.dim_date d on d.date_key = f.scraped_date_key;

-- the snapshot day of the gap analysis (should equal the line above after a full run)
select max(snapshot_date_key) from dwh.fact_skill_gap;

-- live row counts of the main tables
select 'fact_job_post' t, count(*) from dwh.fact_job_post union all
select 'fact_job_skill', count(*) from dwh.fact_job_skill union all
select 'fact_skill_gap (latest snapshot)', count(*) from dwh.fact_skill_gap where snapshot_date_key=(select max(snapshot_date_key) from dwh.fact_skill_gap);

-- jobs without a role, and roles with fewer than 8 jobs
select count(*) filter (where role_key=-1) as jobs_without_role from dwh.fact_job_post;
select r.role_name, count(f.*) jobs from dwh.dim_role r left join dwh.fact_job_post f on f.role_key=r.role_key where r.role_key<>-1 group by 1 having count(f.*)<8 order by 2;

-- share of jobs that publish a salary
select round(100.0*count(*) filter (where salary_min is not null)/count(*),1) as pct_with_salary from dwh.fact_job_post;

-- how far each step has got (run in jobpulse_ods)
select * from ops.watermark;

-- the latest task runs and their status (run in jobpulse_ods)
select dag_id, task_id, status, started_at, rows_in, rows_out from ops.pipeline_run order by started_at desc limit 20;
```

---

## 7. Data quality

Quality is checked at three levels, and a failed check **stops the DAG** instead of passing bad data on.

| Level | Check | Where it runs |
|---|---|---|
| Reconciliation | Source file rows = ODS rows | `check_ods_rows_count_match` |
| | Every ODS row is in STG or was removed on purpose (no key, duplicate) | `check_stg_rows_count_match`, dbt `stg_load_audit_balances` |
| | DWH tables have the rows STG says they should | `check_dwh_rows_count_match` |
| | A mart never loses or duplicates rows of its fact | dbt `mart_rows_match_dwh` |
| Structure | Keys unique and not null; foreign keys; accepted values (`course_type`, `relevance`, `gap_status`…) | dbt generic tests, database constraints |
| | One course = one text: the same course of a university has a single description and prerequisite | dbt `stg_one_text_per_course` |
| | Every STG job and course row finds its dimension rows | dbt `stg_job_dimensions_cover_obt_job`, `stg_university_dimensions_cover_obt_university` |
| | Exactly one `Unknown` row per dimension | dbt `dwh_every_dimension_has_one_unknown_row` |
| | **No NULL in any text column** of STG and the DWH dimensions | dbt `stg_text_columns_have_no_nulls`, `dwh_text_columns_have_no_nulls` |
| Values | No impossible values: salary min > max, min_exp > max_exp, negative counts, expiry before posting, credit hours outside 0-12, semester outside 1-12, match strength out of range | dbt `stg_values_are_in_range` |
| | `demand_pct` in 0-100, `coverage_weight` in 0-1, `gap_score` = `demand_pct × (1 − coverage_weight)`, one university per program | dbt `mart_values_are_consistent` |

**Totals:** 40 dbt tests on STG and 44 on the DWH and the marts (they change when tests are added). All passed on the last run.

**Matching quality** (text → skills and roles) is a rule-based match, not a guarantee. The tool `spark/tools/dictionary_coverage.py` (task `dictionary_coverage` in `initial_load`) reports how much of the skills that employers *list* is recognised by the vocabulary.

---

## 8. Access and security

| What | Where (defaults of `.env.example`) |
|---|---|
| PostgreSQL | `localhost:5433`, user and password from your `.env` |
| Databases | `jobpulse_ods` (schemas `ods`, `ops`), `jobpulse_stg` (`stg`), `jobpulse_dwh` (`dwh`, `mart`) |
| Power BI | connects to `jobpulse_dwh`; use the **`mart`** views (the `dwh` tables are available too) |
| Airflow | `http://localhost:8082` |
| Spark UI / Kafka UI / Jobs API | `http://localhost:8090` / `http://localhost:8088` / `http://localhost:8000` |

**Sensitivity.** All datasets are classified **Public**: job ads that are visible on Wuzzuf, public curricula, and project vocabularies. There is **no personal data** (no applicant names, CVs or contact details). Company names and links are business information from the public ads. Synthetic curricula are marked `synthetic`.
Credentials live only in `.env` (never committed). Respect Wuzzuf's terms of use when you share or republish the job data.

**Read-only access for report users (optional).** The project uses one database user. To give someone read-only access to the marts:

```sql
CREATE ROLE jobpulse_reader LOGIN PASSWORD '<choose-a-password>';
GRANT CONNECT ON DATABASE jobpulse_dwh TO jobpulse_reader;
GRANT USAGE ON SCHEMA mart TO jobpulse_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA mart TO jobpulse_reader;
```

---

## 9. Ownership and support

| Domain | Datasets | Owner | Steward (answers questions) |
|---|---|---|---|
| Job market | S-01 – S-03, S-08, K-01, K-02, jobs tables of ODS/STG/DWH, M-02 – M-04 | JobPulse team | Project maintainer |
| Curricula | S-04, curriculum tables, M-01, M-05 | JobPulse team | Project maintainer |
| Skills and roles | S-05 – S-07, `dim_skill`, `dim_role`, matching helper tables | JobPulse team | Project maintainer |
| Analytics | F-05, F-06, M-06 – M-08 | JobPulse team | Project maintainer |
| Platform | DAGs, `ops.*`, dbt tests | JobPulse team | Project maintainer |

**Questions, errors or requests for a new dataset:** open an issue in the GitHub repository. Please say which dataset, what you expected and what you saw.

---

## 10. Known limits and caveats

1. **Synthetic curricula.** Only 4 universities (13 programs) are `real`; the other 12 are `synthetic`. Do not rank real universities against synthetic ones.
2. **One source.** All jobs come from Wuzzuf and cover Egypt only; the ads are a sample, not the whole market.
3. **Small roles.** Some roles have no job at all and several have fewer than 8 (`low_sample`). Their percentages are unreliable. Count them with the query in section 6.
4. **Salary.** Only a small share of ads publish a salary (about 12% in the last run), in mixed currencies and periods.
5. **Text matching.** Skills are detected by names and aliases. A very generic course description can hide a skill that is really taught (the gap is then overstated), and a weak phrase can create a weak match.
6. **Some jobs have no role**; some match several roles (the longest title keyword wins).
7. **Soft skills** are in the vocabulary but ignored in `fact_program_role`; reports can hide them with `is_soft`.
8. **A job is stored once.** If Wuzzuf later changes an ad (applicants, expiry), the first copy stays.
9. **405 course rows** have no semester in the source.
    A course that appears in several programs of one university is stored once per (university, code) for skill matching: the fullest description is used for all its rows.
10. **Scale.** Each batch recomputes the matching helper tables and the two analysis facts for all jobs. Fine for hundreds of jobs; it would need incremental matching for tens of thousands.

---

## 11. FAQ

**Which table do I use for a dashboard?** The marts (`mart.*`). They are flat, named, tested and always current.

**Where do I start to understand the gap?** `mart_program_summary` (one line per program), then `mart_skill_gap` filtered on one program and role.

**How fresh is the data?** As fresh as the last time someone ran a DAG. Use the queries in [section 6](#6-refresh-and-freshness).

**Why do I see `Not stated`, `Unknown` and NULL?** `Not stated` is missing text, `Unknown` (key -1) is a member the pipeline could not resolve, and NULL is a missing number or date. See [Dictionary §2.4](DATA_DICTIONARY.md#24-missing-values-not-stated-unknown-and-null).

**Why does my count of gaps change when I filter?** `mart_skill_gap` holds one snapshot per scraping day. Filter `is_latest_snapshot = TRUE`.

**Why are some programs missing roles or skills?** Gaps are only computed for roles that are *primary* or *secondary* for the program.

**Can I trust the salary average?** Not as is. Filter one currency and one period first (for example `EGP` and `per month`).

**What does `match_strength` mean?** The confidence that a job or course really involves a skill: 1.0 strong evidence, lower values weaker evidence (see [Dictionary §2.7](DATA_DICTIONARY.md#27-confidence-scores-match_strength)).

**A dataset I need is not here.** Open an issue (section 9). New datasets are added to this catalog when they are added to the pipeline.

---

## 12. Glossary

| Term | Meaning |
|---|---|
| **Program** | A major at a university, for example *Computer Science at Ain Shams University* |
| **Role** | A job family such as *Data Engineer*, assigned from the job title |
| **Skill** | An item of the controlled list in `dim_skill`: `concept`, `tool` or `soft` |
| **Coverage** | How strongly a program teaches a skill (0 to 1) |
| **Gap** | A skill the market asks for that a program teaches little or not at all |
| **Primary / secondary role** | A role that fits a program strongly (fit ≥ 0.50) or moderately (≥ 0.40) |
| **Snapshot** | The state of the gap analysis on one scraping day |
| **Medallion (Bronze / Silver / Gold)** | The layer pattern: raw → clean → modelled |
| **ODS / STG / DWH** | Operational data store (raw) / staging (clean) / data warehouse (star schema) |
| **Dimension / fact** | A table that describes things (a skill, a company) / a table of measurements and links (a job post, a gap) |
| **Grain** | What one row of a table means |
| **Surrogate key** | An id generated by the warehouse; it has no business meaning |
| **Unknown row** | The row with key `-1` that stands for a value that could not be resolved |
| **Watermark** | A marker of how far a pipeline step has processed |
| **Lineage** | The path a dataset took from its sources |
| **Synthetic** | Generated, not collected from a real document |
| **Mart** | A ready-to-use table or view built for reports |

---

## 13. Maintaining this catalog

Update it **in the same change** as the pipeline:

| When you… | Update |
|---|---|
| add or remove a table or view | section 4 (and the counts in section 1), and the [Data Dictionary](DATA_DICTIONARY.md) |
| change what a DAG loads or when | sections 4 (Refresh) and 6 |
| add or change a test | section 7 |
| find a new limitation | section 10 |
| rebuild with new data | the "figures as of" line and the row counts |

### Change log

| Version | Date | Change |
|---|---|---|
| 1.0 | 2026-12-08 | First version: inventory of 66 datasets, lineage, refresh, quality, access, limits, FAQ, glossary |
| 1.1 | 2026-12-09 | Fixed vs changing numbers; one sample query per mart; meaning of *Certified*; refresh table; course-skill row counts explained; new test `stg_one_text_per_course` |

The dbt documentation (`docs/dbt_docs/index.html`) is regenerated with `dbt docs generate --static` and shows lineage and test results automatically.
