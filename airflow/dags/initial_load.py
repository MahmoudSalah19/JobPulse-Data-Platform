"""initial_load: builds everything from scratch. Run it by hand (no schedule).

Built so far:  ODS loads.   (STG, DWH, dbt tests and the mart are added to this DAG in the next steps.)

    load_bridge_to_ods ──────┐
    load_universities_to_ods ─┼──► ods_counts_summary
    load_jobs_to_ods ─────────┘

Every load job empties its ODS table and loads the whole file, then checks the row counts itself.
"""
import os
from datetime import datetime

import psycopg2
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from common import config
from common.ods_tables import ODS_LOADS

JOBS = "/opt/jobpulse/spark/jobs/ods"
SUBMIT = "/opt/jobpulse/spark/bin/submit.sh"


def ods_counts_summary():
    """Print the row count of every ODS table; fail if one is empty."""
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


with DAG("initial_load", start_date=datetime(2026, 1, 1), schedule=None, catchup=False,
         tags=["initial"]) as dag:
    load_bridge = BashOperator(task_id="load_bridge_to_ods",
                               bash_command=f"{SUBMIT} {JOBS}/load_bridge_to_ods.py --mode initial")
    load_universities = BashOperator(task_id="load_universities_to_ods",
                                     bash_command=f"{SUBMIT} {JOBS}/load_universities_to_ods.py --mode initial")
    load_jobs = BashOperator(task_id="load_jobs_to_ods",
                             bash_command=f"{SUBMIT} {JOBS}/load_jobs_to_ods.py --mode initial")
    summary = PythonOperator(task_id="ods_counts_summary", python_callable=ods_counts_summary)

    [load_bridge, load_universities, load_jobs] >> summary
