# JobPulse

Data pipelines of the JobPulse graduation project: what Egyptian FCI curricula teach (54 programs) against what Wuzzuf
tech jobs ask for. The result is a skill-gap table per program and role (`mart.mart_skill_gap`) for a dashboard.

Plan and design: see *JobPulse Pipelines Plan* and *Warehouse Build Guide* (PDF).

## What is built

```
                 ┌──────────────────────── batch (files) ────────────────────────┐
 CSV files ─────►│ initial_load        everything from scratch (ODS, STG, DWH, mart, watermarks)
 (data/)         │ incremental_load    the jobs of jobs_latest.csv (ODS → STG → DWH, mart)
                 └────────────────────────────────────────────────────────────────┘
                 ┌──────────────────────── live (one click) ─────────────────────┐
 scrape_and_stream  runs the scraper; every job it reads goes at once:
   scraper ─► API (FastAPI) ─► Kafka ─► stream-ingest (Spark Structured Streaming) ─► ODS ─► STG ─► DWH
   (jobs the API cannot take wait in data/outbox and are sent in the next run)
   the DAG waits until every job is in the DWH, then runs dbt once (mart + tests) and ends with Success
                 └────────────────────────────────────────────────────────────────┘
```

| Layer | Database / schema | What it holds |
|---|---|---|
| ODS | `jobpulse_ods.ods` | raw text, as it came (`obt_job`, `obt_university`, bridge files) |
| STG | `jobpulse_stg.stg` | cleaned and typed, dimensions without keys, helper tables (`job_role`, `job_skills`, `course_skills`), `load_audit` |
| DWH | `jobpulse_dwh.dwh` | 14 dimensions (key -1 = Unknown) and 6 facts |
| Mart | `jobpulse_dwh.mart` | views for the dashboard, built by dbt |
| Ops | `jobpulse_ods.ops` | `watermark` (how far each step has got), `pipeline_run` |

Services (docker compose): `postgres`, `spark-master`, `spark-worker`, `airflow-*`, `kafka`, `kafka-init`, `kafka-ui`,
`stream-api`, `stream-ingest`.

## Configuration

| File | What goes in it |
|---|---|
| `.env` (not committed, copy from `.env.example`) | everything that differs between machines: passwords, ports, folders, versions, memory, `STREAM_API_KEY` |
| `config/settings.yaml` | settings that are the same for everyone: database and schema names, file names, cleaning rules |
| `scraper/scraper_config.yaml` | the scraper (searches, filters, waits). Its `streaming` section is replaced by the DAG inside Airflow |

## First start (from zero)

1. Install Docker Desktop (WSL2). Copy `.env.example` to `.env` and set your values (`DATA_DIR` = the folder with the CSV files;
   generate the two Airflow keys as the comments say).
2. Put the input files in `DATA_DIR`: `bridge_skills.csv`, `bridge_roles.csv`, `bridge_rules.csv`,
   `universities_one_big_table.csv`, `jobs_one_big_table.csv`, `jobs_latest.csv` (names are in `config/settings.yaml`).
3. `docker compose up -d --build` (the first build takes a while).
   `stream-ingest` stops by itself at this point because the watermarks are empty: that is expected.
4. Airflow: `http://localhost:<AIRFLOW_PORT>`. Trigger **`initial_load`** and wait for Success (it ends by setting the watermarks).
5. `docker compose up -d stream-ingest`, wait about a minute (`docker compose logs -f stream-ingest` shows `Reading jobpulse.jobs.raw`).
6. Trigger **`scrape_and_stream`**. Watch the jobs move: `docker compose logs -f stream-ingest`.

## Daily use

| I want to | Do |
|---|---|
| scrape and load new jobs, live | trigger `scrape_and_stream` (needs `stream-ingest` running) |
| load a jobs file I already have | `docker compose stop stream-ingest`, wait a minute, trigger `incremental_load`, then `docker compose up -d stream-ingest` |
| rebuild everything | `docker compose stop stream-ingest`, trigger `initial_load`, then `docker compose up -d stream-ingest` |
| start over, even Kafka and the databases | `docker compose down -v`, **delete the folder `.stream_state`**, then First start |

Why the rules: `stream-ingest` writes ODS, STG and the DWH all the time, so `initial_load` and `incremental_load` must not run
with it. They check a heartbeat file of the streaming job and stop with a message if it is running; `scrape_and_stream` stops if it is NOT running.
`.stream_state/checkpoint` holds the Kafka offsets the streaming job has read; after `down -v` Kafka starts empty, and old offsets
would make the job skip the new jobs.

## How a job travels (live path)

1. The scraper reads a job page and POSTs the job to `stream-api` (`/jobs`). A job whose page was not read is not sent (retried next run).
2. The API checks the job (link and title) and puts it on the Kafka topic `jobpulse.jobs.raw` (invalid ones are refused with 422).
3. `stream-ingest` reads micro-batches (every 5 s): invalid messages go to `jobpulse.jobs.dlq`, valid ones are added to `ods.obt_job`
   in one transaction (a link that is already in ODS is skipped).
4. After each batch the same code as `incremental_load` runs in the same Spark session: ODS → STG (rows above the watermark `ods_to_stg`),
   then STG → DWH (`stg_to_dwh`). Every step is repeatable (anti joins), so a failure is simply tried again (3 times).
5. `scrape_and_stream` waits until every job of the run is in `dwh.fact_job_post`, then runs `dbt run` (mart) and `dbt test`.

Checks on the way: row counts file ↔ ODS, ODS ↔ STG (`stg.load_audit`), STG ↔ DWH, and the dbt tests (`dbt/tests`, `mart.yml`, `sources_*.yml`).

## Layout

```
docker-compose.yml          all services
.env.example                copy to .env
config/settings.yaml        project settings
postgres/init/              run once, when the Postgres volume is created (databases, ODS, STG, DWH; lib/ = shared dimension DDL)
postgres/checks/            queries to check the result (step1: tables, step2: ODS, step3: STG)
spark/common/               the code of the loads (config, cleaning, matching, steps, checks, stream_pipeline, stream_heartbeat)
spark/jobs/{ods,stg,dwh}    initial load jobs
spark/jobs/incremental/     incremental load jobs (thin wrappers of common/incremental_steps.py)
spark/jobs/streaming/       stream_jobs_to_dwh.py, the streaming job
spark/bin/submit.sh         how every Spark job is launched
airflow/dags/               initial_load, incremental_load, scrape_and_stream
dbt/                        marts (models/mart) and tests (tests/stg, tests/dwh)
streaming/                  the jobs API (FastAPI)
scraper/                    the Wuzzuf scraper, api_sender.py (live sending), its README and SCRAPER_FLOW.md
```

## Good to know

- Init scripts run only when the Postgres volume is created. After you change SQL in `postgres/init`, run `docker compose down -v` (deletes all data).
- Save `.sh` and `.sql` files with LF line endings (`.gitattributes` does this for git).
- The dimensions are defined once, in `postgres/init/lib/dims.sql` (DWH) and `stg_dims.sql` (STG).
- The mart view `mart.mart_skill_gap` has one snapshot per day with new jobs: filter on `is_latest_snapshot` in the dashboard.
- The scraper runs inside the Airflow image (Python 3.8, pandas 2.0.3 pinned). Time zone for run ids: Africa/Cairo.

## Known limitations

- **Scale:** each batch rebuilds `job_role` and `job_skills` for all jobs and recomputes `fact_program_role` and `fact_skill_gap`. This is fine for
  hundreds of jobs (one batch takes about 35–60 s); it would need incremental matching for tens of thousands.
- **Two ways in:** file loads (`incremental_load`) and the stream both write ODS. ODS keeps the first copy of a link. A row loaded from a file with a
  `run_id` older than the watermark would never reach STG; load files in the order the scraper made them.
- A job is stored once: if Wuzzuf changes it later (applicants count, expiry), the first copy stays.
- Soft skills are in the dictionary but are ignored in the program/role fit (`domain = 'soft'`); the dashboard can hide them with `is_soft`.
- 12 jobs have no role and some match several roles (the longest title keyword wins); `STG HELPERS job_role` prints the numbers in the log.
- 305 course rows have no semester in the source data.
- The `tags` column of the jobs is kept but not used.
- Weak aliases only count with other evidence (rule in `stg_matching.py`).
- If `stream-ingest` fails 5 times in a row docker leaves it stopped: look at `docker compose logs stream-ingest --tail 100`, fix, then `docker compose up -d stream-ingest`.
