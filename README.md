# JobPulse

Pipelines for the JobPulse graduation project (Egyptian FCI curricula vs Wuzzuf tech jobs).
Plan and design: see *JobPulse Pipelines Plan* and *Warehouse Build Guide* (PDF).

## Status

| Step | What | State |
|---|---|---|
| 1 | Postgres container, 3 databases, all tables (ODS, STG, DWH, ops) | done |
| 1.5 | Spark, Airflow and dbt containers, wired together and smoke-tested | current |
| 2 | Spark jobs: load the files into ODS | next |
| 3 | First real DAG | |

## Step 1: start Postgres

1. Install Docker Desktop (with WSL2) and DBeaver.
2. Copy `.env.example` to `.env` and set the values for **your** machine (password, port, data folder).
   Use `PG_PORT=5433` if you already have Postgres installed on Windows.
3. From this folder run: `docker compose up -d`
4. Connect with DBeaver: host `localhost`, port = your `PG_PORT`, user and password from `.env`.
   You will see `jobpulse_ods`, `jobpulse_stg`, `jobpulse_dwh` (and `airflow_meta`).
5. Run `postgres/checks/step1_checks.sql` in each database and compare with the expected results in the comments.

## Where configuration lives

| File | What goes in it |
|---|---|
| `.env` (not committed, copy from `.env.example`) | Anything that can differ between team members: passwords, ports, folders on your PC, tool versions |
| `config/settings.yaml` | Project settings that are the same for everyone: database and schema names, landing file names |

No password, port or path is written anywhere else. The scraper gets its own config file the same way.

## Layout

```
docker-compose.yml        Postgres (more services are added in later steps)
.env.example              copy to .env
config/settings.yaml      project settings
postgres/init/            run once, when the Postgres volume is first created
  01_create_databases.sh  creates the databases (and the airflow role and database)
  10_ods.sql              ods and ops schemas
  20_stg.sql              stg schema
  30_dwh.sql              dwh and mart schemas
  lib/dims.sql            the 14 dimensions, shared by stg and dwh
  lib/seed_unknown.sql    the Unknown row (key -1) of every dimension
  lib/facts.sql           the 6 facts
postgres/checks/          queries to check the result
spark/Dockerfile          Spark + PostgreSQL JDBC driver
spark/common/             config.py (reads .env + settings.yaml), session.py
spark/bin/submit.sh       how every Spark job is launched
spark/jobs/               the jobs (smoke_test.py for now)
airflow/Dockerfile        Airflow + Java + pyspark + dbt venv
airflow/dags/             DAGs (infra_smoke_test.py for now)
dbt/                      dbt_project.yml, profiles.yml (targets stg, dwh), models/, tests/
```

## Good to know

- **Init scripts run only once**, when the volume is first created. After you change any SQL in
  `postgres/init`, run `docker compose down -v` and then `docker compose up -d`.
  **`down -v` deletes all data**, so take a `pg_dump` first if you loaded something you need.
- Save `.sh` and `.sql` files with **LF** line endings (`.gitattributes` does this for git).
- The dimensions are defined once, in `lib/dims.sql`, and used by both stg and dwh.
  Change a dimension there, never in two places.
- Data types: ODS is all TEXT; STG and DWH are typed (see the plan, section 2).

## Step 1.5: start everything and check the wiring

1. Add the new keys from `.env.example` to your `.env` (versions, Spark memory, ports, Airflow login, the two secret keys).
2. Put the CSV files directly in your `DATA_DIR` folder (same names as `config/settings.yaml`).
3. `docker compose up -d --build` (the first build downloads a few GB and takes a while).
4. Open Airflow at `http://localhost:<AIRFLOW_PORT>` (login from `.env`) and Spark at `http://localhost:<SPARK_UI_PORT>`
   (you should see 1 worker, ALIVE).
5. In Airflow, un-pause and trigger the DAG `infra_smoke_test`. All 4 tasks must turn green:
   `postgres_reachable` -> `spark_job` -> `dbt_debug_stg` and `dbt_debug_dwh`.

How the pieces find each other: by service name inside the Docker network
(`postgres`, `spark-master`, `airflow-scheduler`). `DATA_DIR` is mounted as `/data` everywhere.
Spark jobs run in *client mode*: the driver lives in the `airflow-scheduler` container and the worker connects back to it.
dbt is installed in its own virtualenv inside the Airflow image (no separate container).
