# JobPulse Data Quality

> **What this is.** How JobPulse keeps its data correct, which rules it enforces, which checks run and where, what the known weaknesses of the data are, and what to do when a check fails.
> Related: [Data Catalog](DATA_CATALOG.md) (what each dataset is and how far to trust it), [Data Dictionary](DATA_DICTIONARY.md) (column meanings), [Architecture](ARCHITECTURE.md) (why it is built this way).

## Contents
1. [Approach](#1-approach)
2. [Quality rules (policies)](#2-quality-rules-policies)
3. [Controls by layer](#3-controls-by-layer)
4. [The dbt tests](#4-the-dbt-tests)
5. [Matching quality](#5-matching-quality)
6. [Known data limitations](#6-known-data-limitations)
7. [Quality scorecard: live queries](#7-quality-scorecard-live-queries)
8. [When a check fails](#8-when-a-check-fails)
9. [Adding a new check](#9-adding-a-new-check)

---

## 1. Approach

Quality is built into the pipeline, not checked afterwards:

1. **Prevent.** Raw data is kept untouched (ODS); cleaning happens in one place (STG); the warehouse enforces keys and foreign keys.
2. **Detect.** Row counts are reconciled between every two layers, and dbt tests check structure, values and consistency.
3. **Stop.** A failed check stops the Airflow DAG. Bad data is never passed on silently.
4. **Disclose.** What cannot be fixed is flagged in the data (`data_origin`, `low_sample`, `match_strength`, `fit_source`) and documented in section 6, so a reader can judge a result.

| Quality dimension | How it is controlled |
|---|---|
| **Completeness** | Row-count reconciliation file ↔ ODS ↔ STG ↔ DWH; `stg.load_audit` explains every removed row |
| **Uniqueness** | Unique keys and links; duplicates removed in STG; one text per course; one `Unknown` row per dimension |
| **Validity** | Types set in STG; accepted values (`course_type`, `relevance`, `gap_status`); ranges (salary, experience, credit hours, semester, scores) |
| **Consistency** | Foreign keys in the DWH; marts have the same rows as their facts; the gap formula is recomputed by a test |
| **Missing values** | One policy (section 2.1) and tests that no text column has NULL |
| **Timeliness** | Watermarks, a snapshot date on the gap analysis, and freshness queries (see the Catalog) |
| **Accuracy** | The weakest dimension for text matching: measured and disclosed (sections 5 and 6) |

---

## 2. Quality rules (policies)

### 2.1 Missing values
| Kind of column | Missing value is | Where it is applied |
|---|---|---|
| Descriptive **text** | `Not stated` | STG, after duplicates are removed |
| **Numbers, dates, booleans** | `NULL` | stays `NULL`: a made-up `0` would be wrong |
| A **dimension member** that cannot be found | the `Unknown` row, key `-1` | DWH fact loading |
| Identifying columns (`link`, `university`, `course_code`, `program_id`, ...) | the row is removed (it cannot be identified) | STG, counted in `stg.load_audit` |

Rows where every descriptive column of a dimension is `Not stated` are not dimension members: the fact points to `Unknown` instead.

### 2.2 Duplicates
- A job is identified by its **link**; ODS keeps the first copy, so a repeated message adds nothing.
- Exact duplicate rows in the curriculum are removed in STG (30 in the current file).
- Of several rows with the same key, STG keeps the **most complete** one.
- One course of a university has **one text**: all its rows get the fullest description and the existing prerequisite code, so the warehouse creates one `dim_course` row for it.

### 2.3 Unknown members
Every dimension has exactly one row with key `-1`. It keeps facts that could not be linked countable. A test checks that each dimension has exactly one.

### 2.4 Data origin
Every program-related row carries `data_origin`: `real` (published study plan) or `synthetic` (generated). Reports must filter on it before drawing a conclusion about a university.

### 2.5 Confidence flags
| Flag | Where | Meaning |
|---|---|---|
| `match_strength` | job and course skill facts | How sure the text match is (jobs 0.50 to 1.00, courses 0.30 to 1.00; courses under 0.50 are dropped from the gap) |
| `low_sample` | role and skill marts | The role has fewer than 8 jobs: percentages are unstable |
| `fit_source` | program-role fit | `data` (computed) or `manual_prior` (an estimate by the project owner, used when a role has too few jobs) |
| `has_primary_evidence` | coverage and gap | At least one course shows the skill with strength ≥ 0.5 |

---

## 3. Controls by layer

| Layer | Control | What it proves | Stops the DAG? |
|---|---|---|---|
| Source → ODS | `file_vs_ods` (before Spark starts) | What in a landing file is new and what ODS already has | Reports; nothing is lost |
| | `check_ods_rows_count_match` | Every landing file has as many rows as its ODS table | Yes |
| ODS → STG | `check_stg_rows_count_match` and `stg.load_audit` | ODS rows = STG rows + rows removed on purpose (no key, duplicate) | Yes |
| | dbt tests on STG (section 4) | Keys, values, completeness of text, dimension coverage | Yes |
| STG → DWH | `check_dwh_rows_count_match` | Every STG dimension row is in the DWH; every fact has the rows its STG source says it must have | Yes |
| | database constraints | Primary keys, unique keys and foreign keys of the warehouse | Yes (the load fails) |
| DWH → marts | dbt tests on the DWH and marts | Marts match their facts; values and the gap formula are consistent | Yes |
| Streaming | job validation in the API, dead-letter topic | A job without a link or title is refused (422); an invalid message goes to `jobpulse.jobs.dlq` | The message is set aside, the stream continues |
| Whole system | the Airflow run itself | Order and dependencies; a red task shows exactly where | n/a |

---

## 4. The dbt tests

**40 tests on STG** (`dbt test --target stg --select tag:stg`) and **44 on the DWH and marts** (`dbt test --target dwh --select tag:mart tag:dwh`). The numbers change when tests are added.

### 4.1 Custom tests (`dbt/tests`)

| Test | Layer | Fails when |
|---|---|---|
| `stg_load_audit_balances` | STG | `ods_rows` ≠ `stg_rows` + removed rows for any table |
| `stg_text_columns_have_no_nulls` | STG | any text column of any STG table has a NULL (columns are read from the database, so new columns are covered automatically) |
| `stg_values_are_in_range` | STG | `salary_min` > `salary_max`; `min_exp` > `max_exp`; negative vacancies or applicants; a job that expires before it is posted; credit hours outside 0 to 12; semester outside 1 to 12; job match strength outside 0.50 to 1.00; course match strength outside 0.30 to 1.00 |
| `stg_job_dimensions_cover_obt_job` | STG | a job row cannot find its row in a job dimension (company, location, work, salary terms, level, date) |
| `stg_university_dimensions_cover_obt_university` | STG | a course row cannot find its university, faculty, program or term |
| `stg_dim_course_natural_key_is_unique` | STG | the same course appears twice in `dim_course` |
| `stg_one_text_per_course` | STG | the same course of a university has more than one description or prerequisite |
| `dwh_every_dimension_has_one_unknown_row` | DWH | a dimension has no `Unknown` row, or more than one |
| `dwh_text_columns_have_no_nulls` | DWH | any text column of a dimension has a NULL |
| `mart_rows_match_dwh` | Marts | a mart has a different number of rows than its fact |
| `mart_values_are_consistent` | Marts | `demand_pct` outside 0 to 100; `coverage_weight` outside 0 to 1; `gap_score` differs from `demand_pct × (1 − coverage_weight)`; a program with courses of more than one university; a real gap row pointing to an `Unknown` key |

### 4.2 Column tests (in the `.yml` files)
`not_null` and `unique` on keys and links; `accepted_values` for `course_type` (`compulsory`, `elective`, `project`), `relevance` (`primary`, `secondary`, `weak`, `unknown`), `fit_source` (`data`, `manual_prior`) and `gap_status` (`gap`, `partial`, `covered`); `relationships` from the matching tables to the skill and role dimensions.

A dbt test returns the **failing rows**: zero rows means the test passed, and a failing test shows which rows are wrong.

---

## 5. Matching quality

Linking text to skills and roles is rule-based (see [Architecture, D12](ARCHITECTURE.md#d12--rule-based-matching-with-a-bridge-vocabulary)). It is the least certain part of the data, so it is measured:

- **Vocabulary coverage.** `spark/tools/dictionary_coverage.py` (task `dictionary_coverage` in `initial_load`) reports how many of the skills that employers *list* on the ad are understood by the vocabulary, and names the listed skills that no entry understands. Those are candidates for a new alias or a new skill. It changes nothing in the database and writes `data/reports/listed_skills_coverage.csv`.
  ```powershell
  docker compose exec airflow-scheduler python /opt/jobpulse/spark/tools/dictionary_coverage.py --top 50
  ```
- **Weak aliases.** An alias that is a common word only counts with other evidence (rule in `stg_matching.py`), to avoid false matches.
- **Strength by evidence.** A skill found in the title or the listed skills is stronger than one found only in a long description.
- **Improving it.** Add an alias or a skill to `data/bridge_skills.csv` (or a rule to `bridge_rules.csv`), then run `initial_load`.

---

## 6. Known data limitations

These are properties of the data, not pipeline defects. They are the reason for the confidence flags.

| Limitation | Effect | How to handle it |
|---|---|---|
| 12 of 16 universities are `synthetic` | Results for them are demonstration data | Filter `data_origin = 'real'` for any statement about a university |
| One source (Wuzzuf), Egypt only; a sample of the market | Results describe the sample, not all jobs | State the sample size next to a conclusion |
| Small roles | Some roles have no job or fewer than 8 (`low_sample`); `fact_program_role` uses `manual_prior` for them | Ignore `low_sample` rows for conclusions |
| Salary is hidden in most ads | Averages rest on a small share of jobs and mix currencies and periods | Filter one currency and one period first |
| About 400 course rows have no semester | Term-based reports miss them | Those rows keep `semester` as `NULL` |
| Generic course descriptions | A skill that is really taught may not be detected, so a gap can be overstated | Read `has_primary_evidence` and `course_count` |
| Some jobs match no role, some match several | A few jobs have `Unknown` as role; the longest title keyword wins | Count them (section 7) |
| A job is stored once | Later changes on Wuzzuf (applicants, expiry) are not updated | Known limitation of the incremental design |
| Soft skills | In the vocabulary but ignored in the program-role fit | Filter with `is_soft` |

---

## 7. Quality scorecard: live queries

Run these in `jobpulse_dwh` (for example `docker exec jobpulse_postgres psql -U postgres -d jobpulse_dwh -c "..."`). Values change with every load, so use them to **watch a trend**, not as fixed targets. The last column shows what the build of 2026-12-07 gave.

| Measure | Query | Last run |
|---|---|---|
| Jobs with a role (%) | `select round(100.0*count(*) filter (where role_key<>-1)/count(*),1) from dwh.fact_job_post;` | 97.3 |
| Jobs with a published salary (%) | `select round(100.0*count(*) filter (where salary_min is not null)/count(*),1) from dwh.fact_job_post;` | 12.1 |
| Jobs with an unknown location (%) | `select round(100.0*count(*) filter (where location_key=-1)/count(*),1) from dwh.fact_job_post;` | 0.0 |
| Jobs with an unknown company (%) | `select round(100.0*count(*) filter (where company_key=-1)/count(*),1) from dwh.fact_job_post;` | 0.0 |
| Courses without a description (%) | `select round(100.0*count(*) filter (where course_description='Not stated')/count(*),1) from dwh.dim_course where course_key<>-1;` | 1.2 |
| Programs by origin | `select data_origin, count(*) from mart.mart_program_summary group by 1;` | real 13, synthetic 41 |
| Roles with fewer than 8 jobs | `select count(*) filter (where low_sample), count(*) from mart.mart_role_demand;` | 22 of 41 |
| Program-role fit by source | `select fit_source, count(*) from dwh.fact_program_role group by 1;` | data 1,026, manual_prior 1,188 |

---

## 8. When a check fails

| What fails | Likely cause | What to do |
|---|---|---|
| `check_ods_rows_count_match` | A file in `data/` is missing or empty | The log shows the row count of each file; fix the file, run again |
| `check_stg_rows_count_match` or `stg_load_audit_balances` | ODS was edited by hand, or the audit is stale | Clear `load_new_jobs_to_stg` with **Downstream** so it runs again |
| `check_dwh_rows_count_match` | A DWH load stopped half-way | Read the table in the log; rerun the failed task (loads are repeatable) |
| `stg_text_columns_have_no_nulls` / `dwh_text_columns_have_no_nulls` | A new text column was added without filling `Not stated` | Add the column to `fill_not_stated` in `stg_cleaning.py` |
| `stg_values_are_in_range` | A scraper or parsing change produced impossible values | The test lists the offending row ids; fix the parsing rule or the source |
| `stg_job_dimensions_cover_obt_job` / `..._university` | A dimension was not rebuilt after a load | Run the dimension tasks again, then the test |
| `stg_one_text_per_course` | The course rule in `stg_cleaning.py` was changed or bypassed | Check `same_course_same_text` |
| `dwh_every_dimension_has_one_unknown_row` | Unknown rows were deleted or duplicated | Re-seed them (`postgres/init/lib/seed_unknown.sql`) |
| `mart_rows_match_dwh` | A mart's join duplicated or dropped rows | Check the mart's joins, then `dbt run` |
| `mart_values_are_consistent` | A formula or a join changed | The test lists the failing keys; fix the mart or the fact |
| Messages in `jobpulse.jobs.dlq` | Invalid jobs from the scraper | Open Kafka UI (`http://localhost:8088`), read the reason, fix the scraper |

General rule: read the task log first (every check prints a table of what it compared), fix the cause, then **clear the failed task** instead of rebuilding everything.

---

## 9. Adding a new check

1. **Pick the kind.** A structural rule on one column goes in the `.yml` (`not_null`, `unique`, `accepted_values`, `relationships`). A rule across rows or tables is a singular SQL test in `dbt/tests/stg` or `dbt/tests/dwh`: a query that returns the **failing rows**.
2. **Tag it** with `config(tags=['stg'])`, `['dwh']` or `['mart']` so the right DAG task runs it.
3. **Test it both ways:** it passes on good data, and it fails on a deliberately broken row.
4. **Document it:** add it to the table in section 4 and to the quality section of the [Data Catalog](DATA_CATALOG.md).
