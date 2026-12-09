# JobPulse Architecture and Design Decisions

> **What this is.** How JobPulse is built and **why** it is built that way: the layers, the main design decisions with their trade-offs, how failures are handled, and what would change at a larger scale.
> For *what is in each table* see the [Data Catalog](DATA_CATALOG.md) and the [Data Dictionary](DATA_DICTIONARY.md). For *how to run it* see the [README](../README.md).

## Contents
1. [The problem and the goal](#1-the-problem-and-the-goal)
2. [System overview](#2-system-overview)
3. [Design principles](#3-design-principles)
4. [Design decisions](#4-design-decisions)
5. [How the analysis works](#5-how-the-analysis-works)
6. [Reliability: what happens when something fails](#6-reliability-what-happens-when-something-fails)
7. [Scale and what I would change](#7-scale-and-what-i-would-change)
8. [Technology summary](#8-technology-summary)

---

## 1. The problem and the goal

Egyptian computer-science students choose programs without knowing how well those programs match what employers ask for. JobPulse answers one question with data:

> **For a given program and a given job role, which skills does the market ask for that the program does not teach?**

Two worlds have to be joined, and they do not share an identifier:

| World | Source | Shape |
|---|---|---|
| The market | Wuzzuf job ads (scraped) | Free text: titles, requirements, a list of skills |
| The curriculum | Published study plans of 54 programs (16 universities) | Free text: course names and descriptions |

The bridge between them is a **controlled vocabulary** of skills and roles (the three `bridge_*.csv` files). Both worlds are translated into that vocabulary, and the gap is computed in it.

---

## 2. System overview

![System design](system_design.png)

![Data flow](dataflow.png)

The pipeline has four layers (the *medallion* pattern), and two ways to bring data in.

| Layer | Where | Role |
|---|---|---|
| **Bronze, ODS** | `jobpulse_ods.ods` | The data exactly as received, all text. Nothing is changed or removed. |
| **Silver, STG** | `jobpulse_stg.stg` | Cleaned and typed. Duplicates removed, names normalised, missing text set to `Not stated`, skills and roles matched. |
| **Gold, DWH** | `jobpulse_dwh.dwh` | A star schema: 14 dimensions and 6 facts, with foreign keys enforced. |
| **Marts** | `jobpulse_dwh.mart` | dbt views with names instead of keys, one flat table per question, read by Power BI. |

**Two ways in**
- **Batch:** CSV files in `data/`, loaded by the DAGs `initial_load` (rebuild everything) and `incremental_load` (add new jobs).
- **Live:** `scrape_and_stream` runs the scraper; every job goes scraper → FastAPI → Kafka → Spark Structured Streaming → ODS → STG → DWH, job by job.

---

## 3. Design principles

1. **Never lose raw data.** ODS keeps the input untouched, so every other layer can be rebuilt from it.
2. **Clean once, in one place.** All cleaning and NULL handling happens in STG. The DWH receives clean data and only models it.
3. **Every step can be repeated.** A step that runs twice gives the same result as running once, so a failure is handled by trying again.
4. **A check failure stops the pipeline.** Bad or missing data is never passed on silently; row counts are reconciled between every two layers.
5. **Be honest about uncertainty.** Matching is rule-based and flags how sure it is (`match_strength`); generated data is marked `synthetic`; small samples are marked `low_sample`.
6. **One code path for batch and live.** The live path calls the same functions as `incremental_load`, so the two cannot drift apart.

---

## 4. Design decisions

Each decision says what was chosen, why, and what it costs.

| # | Decision | Short reason |
|---|---|---|
| D1 | Medallion layers (ODS, STG, DWH, marts) | Separate "as received", "clean" and "modelled" |
| D2 | ODS stores everything as text | Loading can never fail on a bad value |
| D3 | Cleaning and NULL handling only in STG | The DWH is clean by construction |
| D4 | Star schema with an `Unknown` row and enforced foreign keys | Reliable joins, no silently lost facts |
| D5 | PostgreSQL as the warehouse | One engine, enough for this volume, enforces constraints |
| D6 | Spark for the loads | Same engine for batch and streaming |
| D7 | Airflow only orchestrates | Clear split: Airflow decides, Spark moves data |
| D8 | dbt only for marts and tests | SQL views and tests are what dbt does best |
| D9 | Kafka + FastAPI for the live path | The scraper does not depend on the database |
| D10 | Watermarks and repeatable steps | Safe retries, no double loading |
| D11 | A heartbeat keeps batch and stream apart | They write the same tables |
| D12 | Rule-based matching with a bridge vocabulary | Explainable, editable, deterministic |
| D13 | A transparent gap formula | Anyone can recompute a number by hand |
| D14 | Synthetic curricula, clearly marked | Coverage for all programs without faking real data |

### D1 · Medallion layers
**Chosen:** ODS → STG → DWH → marts, each in its own schema (ODS, STG and DWH in separate databases).
**Why:** each layer has one job, so a problem is easy to place: a wrong raw value is an ODS question, a wrong cleaning rule is STG, a wrong join is DWH. The row-count checks between layers prove that nothing was lost on the way.
**Cost:** the same data is stored three times. Acceptable at this size.

### D2 · ODS stores everything as text
**Chosen:** every ODS column is text, loaded as is.
**Why:** a load can never fail because of a bad date or number, and the original value is always available to investigate. Conversion and validation belong to the next layer.
**Cost:** ODS is not directly useful for analysis.

### D3 · Cleaning and NULL handling only in STG
**Chosen:** STG removes duplicates (keeping the most complete row), normalises names, converts types, and replaces missing **text** with `Not stated`. Missing numbers and dates stay `NULL`. Courses that appear in several programs are given one description (the fullest).
**Why:** analysts and Power BI never meet a blank label, and the rule lives in one place. A text column with `NULL` is a reporting bug waiting to happen; dbt tests (`*_text_columns_have_no_nulls`) enforce it.
**Cost:** `Not stated` must be treated as "missing" by the matching code; that is handled in `stg_matching.py`.

### D4 · Star schema, `Unknown` row, enforced foreign keys
**Chosen:** 14 dimensions, each with a row with key `-1` (`Unknown`), and 6 facts with enforced foreign keys.
**Why:** a fact whose dimension value could not be resolved still has to be counted. It points to `-1` instead of being dropped by an inner join, and the foreign key guarantees no fact points to a missing row. Measures such as "jobs per role" stay correct.
**Cost:** reports must decide whether to show or hide the `Unknown` member.

### D5 · PostgreSQL as the warehouse
**Chosen:** PostgreSQL 16 for all three databases.
**Why:** the data is small (thousands of rows), PostgreSQL enforces keys and constraints, it is easy to run locally in Docker, and Power BI connects to it directly. A cloud warehouse would add cost and setup with no benefit at this volume.
**Cost:** it would not scale to very large data (see section 7).

### D6 · Spark for the loads
**Chosen:** Apache Spark for cleaning, matching and loading, including Structured Streaming for the live path.
**Why:** the same functions run in batch and in streaming (principle 6), and the project is built to show a realistic data-engineering stack. Spark SQL also expresses the lift and coverage calculations clearly.
**Cost:** for hundreds of jobs Spark is more machinery than needed; it pays off only if the data grows.

### D7 · Airflow only orchestrates
**Chosen:** Airflow DAGs start jobs and run checks; they move no data themselves.
**Why:** the logic stays in testable Python modules (`spark/common`), and the DAG shows order, dependencies and status. A failed task can be cleared and re-run from the UI.
**Cost:** one more service to run.

### D8 · dbt only for marts and tests
**Chosen:** dbt builds the mart views and runs the data tests. The dimensions and facts are loaded by Spark.
**Why:** surrogate keys, foreign keys and incremental inserts into the DWH fit a code-based load. Marts are pure SQL views, and tests, descriptions and lineage documentation are exactly what dbt gives for free.
**Cost:** two tools touch the warehouse; the boundary is clear (Spark writes `dwh`, dbt writes `mart`).

### D9 · Kafka and FastAPI for the live path
**Chosen:** the scraper POSTs each job to a FastAPI service, which validates it and publishes to Kafka; a Spark streaming job consumes it. Invalid messages go to a dead-letter topic.
**Why:** the scraper never talks to the database, so a slow or down database cannot lose scraped jobs. If the API is down, jobs wait in `data/outbox` and are sent next run. Kafka keeps the messages, so the consumer can restart and catch up; the dead-letter topic keeps bad messages for inspection instead of blocking the stream.
**Cost:** four more services (API, Kafka, Kafka init, streaming job).

### D10 · Watermarks and repeatable steps
**Chosen:** `ops.watermark` records how far each step has processed (`ods_to_stg`, `stg_to_dwh`). ODS keeps the first copy of a job link. STG to DWH inserts only rows that are not yet there (a left anti join).
**Why:** any step can be retried, or the same message delivered twice, without creating duplicates. A failed pipeline is tried 3 times; a batch that did not finish is run again from the Kafka checkpoint.
**Cost:** a job is stored once; if Wuzzuf later changes it, the first copy stays (a known limitation).

### D11 · A heartbeat keeps batch and stream apart
**Chosen:** the streaming job touches a heartbeat file every 10 seconds. `initial_load` and `incremental_load` refuse to run while it is alive; `scrape_and_stream` refuses to run when it is not.
**Why:** the streaming job and the batch DAGs write the same tables, and `initial_load` empties them. Running both would corrupt the data, so the rule is enforced in code instead of left to the operator's memory.
**Cost:** the operator must stop the stream before a batch load and wait about a minute.

### D12 · Rule-based matching with a bridge vocabulary
**Chosen:** skills and roles are detected by whole-word matching of names and aliases from `bridge_skills.csv` and `bridge_roles.csv`; a match gets a `match_strength` by where it was found (title or listed skills, requirements, description). Rules and thresholds live in `bridge_rules.csv`.
**Why:** it is explainable (you can see which word caused a match), editable by changing a CSV, deterministic, and needs no training data. A machine-learning model would be hard to justify and debug with this little data.
**Cost:** it misses skills phrased in unusual ways, and a generic course description can hide a skill that is really taught.

### D13 · A transparent gap formula
**Chosen:** `gap_score = demand_pct × (1 − coverage_weight)`. `demand_pct` is the share of the role's jobs that ask for the skill; `coverage_weight` is how strongly the program teaches it (course `match_strength`, weighted by course type: compulsory 1.0, elective 0.6, project 0.3).
**Why:** a number in a report can be recomputed by hand and explained to a non-technical reader. A skill is a big gap only when demand is high **and** teaching is low.
**Cost:** it is a simple model; it does not know how skills depend on each other.

### D14 · Synthetic curricula, clearly marked
**Chosen:** 4 universities have real study plans; the other 12 are generated. Every program row carries `data_origin = real | synthetic`.
**Why:** the pipeline and the dashboard can be built and tested on all 54 programs. The flag lets every report separate real conclusions from demonstration data.
**Cost:** results for synthetic universities must never be presented as real.

---

## 5. How the analysis works

1. **Translate jobs.** Each job's title is matched to a **role**; its text to **skills** with a `match_strength` (`fact_job_skill`).
2. **Translate courses.** Each course is matched to **skills** (`fact_course_skill`); a match is kept only if `match_strength ≥ 0.5`.
3. **Fit a program to a role** (`fact_program_role`). For each role, the skills that are *distinctive* for it (demand in the role compared with all jobs, the "lift") are found. A program's fit is how well its courses cover those skills: `data_fit = 0.7 × concept fit + 0.3 × tool fit`. `data_fit ≥ 0.50` is *primary*, `≥ 0.40` *secondary*, otherwise *weak*. A role with too few jobs (under 8) uses a manual estimate from `bridge_rules.csv` instead (`fit_source = manual_prior`).
4. **Compute the gap** (`fact_skill_gap`) for every primary and secondary role of every program, per skill, as in D13. One snapshot is kept per scraping day.
5. **Publish** through the marts; the dashboard filters the latest snapshot.

---

## 6. Reliability: what happens when something fails

| Failure | What happens |
|---|---|
| A load step fails | The Airflow task turns red; clear it and run again (steps are repeatable). |
| A file and its table differ in row count | The DAG stops with a table of what was compared. |
| A streaming batch fails | The pipeline is retried 3 times; after the last failure the job stops with the error, Docker restarts it up to 5 times, then leaves it stopped. |
| The streaming job restarts | It reads the Kafka offsets from its checkpoint and finishes the batch that was not completed. |
| The API is down | The scraper keeps jobs in `data/outbox` and sends them in the next run. |
| A job message is invalid | It goes to the dead-letter topic `jobpulse.jobs.dlq`, and the stream continues. |
| The streaming job has no watermark | It stops with a clear message: run `initial_load` first. |
| A data test fails | The dbt task turns red and its log shows the failing rows; fix the cause and clear the task. |

---

## 7. Scale and what I would change

The project is sized for **hundreds to a few thousand jobs**. Known limits (also in the [README](../README.md#known-limitations)):
- Each batch recomputes the matching helper tables and the two analysis facts for **all** jobs (about 35 to 60 seconds). For tens of thousands of jobs, matching and the gap facts should become incremental.
- Both the file loads and the stream write ODS, and ODS keeps the first copy of a link, so a job changed on Wuzzuf later is not updated.

**What I would change next**
- Make the matching incremental, and add a lightweight semantic fallback (for example embeddings) for skills that the word rules miss, keeping the rule-based result as the explainable baseline.
- Schedule the batch DAGs and add alerting on task failures.
- Replace the single database user with read-only roles for report users.
- Add more job sources than Wuzzuf, and real study plans for the remaining universities.

---

## 8. Technology summary

| Need | Choice |
|---|---|
| Packaging | Docker Compose |
| Warehouse | PostgreSQL 16 |
| Processing | Apache Spark 3.5 (batch and Structured Streaming) |
| Orchestration | Apache Airflow 2.10 |
| Modelling and tests | dbt |
| Messaging | Apache Kafka |
| Live ingestion API | FastAPI |
| Scraping | Python (Wuzzuf scraper) |
| Reporting | Power BI (reads the `mart` schema) |
