"""initial_load: builds everything from scratch. Run it by hand (no schedule).

Built so far:  ODS loads.   (STG, DWH, dbt tests and the mart are added to this DAG in the next steps.)

    load_bridge_to_ods ──────┐
    load_universities_to_ods ─┼──► ods_counts_summary
    load_jobs_to_ods ─────────┘

Every load job empties its ODS table and loads the whole file, then checks the row counts itself.

Style: TaskFlow API. "@task.bash" = the function returns a shell command; "@task" = the function is Python.
The function name is the task name.
"""
from datetime import datetime

from airflow.decorators import dag, task

JOBS = "/opt/jobpulse/spark/jobs/ods"
SUBMIT = "/opt/jobpulse/spark/bin/submit.sh"


@dag(dag_id="initial_load", start_date=datetime(2026, 1, 1), schedule=None, catchup=False,
     tags=["initial"])
def initial_load():

    @task.bash
    def load_bridge_to_ods() -> str:
        return f"{SUBMIT} {JOBS}/load_bridge_to_ods.py --mode initial"

    @task.bash
    def load_universities_to_ods() -> str:
        return f"{SUBMIT} {JOBS}/load_universities_to_ods.py --mode initial"

    @task.bash
    def load_jobs_to_ods() -> str:
        return f"{SUBMIT} {JOBS}/load_jobs_to_ods.py --mode initial"

    @task
    def ods_counts_summary():
        """Print the row count of every ODS table; fail if one is empty."""
        import psycopg2
        from common import config
        from common.ods_tables import ODS_LOADS

        schema = config.settings()["schemas"]["ods"]
        empty = []
        with psycopg2.connect(**config.pg_connect_args("ods")) as con, con.cursor() as cur:
            for table in ODS_LOADS:
                cur.execute(f'SELECT count(*) FROM "{schema}"."{table}"')
                n = cur.fetchone()[0]
                print(f"{schema}.{table}: {n} rows")
                if n == 0:
                    empty.append(table)
        if empty:
            raise RuntimeError(f"Empty ODS tables: {empty}")

    [load_bridge_to_ods(), load_universities_to_ods(), load_jobs_to_ods()] >> ods_counts_summary()


initial_load()