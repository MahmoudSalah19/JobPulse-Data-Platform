"""Infrastructure check (not part of the pipeline). Trigger it by hand in the Airflow UI.
Delete this file after Step 2 is working."""
import os
from datetime import datetime

import psycopg2
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

DBS = [os.environ["DB_ODS"], os.environ["DB_STG"], os.environ["DB_DWH"]]


def check_postgres():
    for db in DBS:
        with psycopg2.connect(host=os.environ["PG_HOST"], port=os.environ["PG_INTERNAL_PORT"],
                              user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"],
                              dbname=db) as con, con.cursor() as cur:
            cur.execute("select count(*) from information_schema.tables where table_schema not in ('pg_catalog','information_schema')")
            print(f"{db}: connected, {cur.fetchone()[0]} tables")


with DAG("infra_smoke_test", start_date=datetime(2026, 1, 1), schedule=None, catchup=False,
         tags=["infra"]) as dag:
    pg = PythonOperator(task_id="postgres_reachable", python_callable=check_postgres)
    spark = BashOperator(task_id="spark_job",
                         bash_command="/opt/jobpulse/spark/bin/submit.sh /opt/jobpulse/spark/jobs/smoke_test.py")
    dbt_stg = BashOperator(task_id="dbt_debug_stg", bash_command="cd /opt/jobpulse/dbt && dbt debug --connection --target stg")
    dbt_dwh = BashOperator(task_id="dbt_debug_dwh", bash_command="cd /opt/jobpulse/dbt && dbt debug --connection --target dwh")
    pg >> spark >> [dbt_stg, dbt_dwh]
