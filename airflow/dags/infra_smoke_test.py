"""Infrastructure check (not part of the pipeline). Trigger it by hand in the Airflow UI.
Keep it: it is a quick way to check that everything is still connected after any change to the setup.

    postgres_reachable ──► spark_job ──┬──► dbt_debug_stg
                                       └──► dbt_debug_dwh
"""
from datetime import datetime

from airflow.decorators import dag, task


@dag(dag_id="infra_smoke_test", start_date=datetime(2026, 1, 1), schedule=None, catchup=False,
     tags=["infra"])
def infra_smoke_test():

    @task
    def postgres_reachable():
        """Airflow can connect to the three databases."""
        import os

        import psycopg2

        for db in (os.environ["DB_ODS"], os.environ["DB_STG"], os.environ["DB_DWH"]):
            with psycopg2.connect(host=os.environ["PG_HOST"], port=os.environ["PG_INTERNAL_PORT"],
                                  user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"],
                                  dbname=db) as con, con.cursor() as cur:
                cur.execute("select count(*) from information_schema.tables "
                            "where table_schema not in ('pg_catalog','information_schema')")
                print(f"{db}: connected, {cur.fetchone()[0]} tables")

    @task.bash
    def spark_job() -> str:
        """Spark reads and writes Postgres and reads a file from the data folder."""
        return "/opt/jobpulse/spark/bin/submit.sh /opt/jobpulse/spark/jobs/smoke_test.py"

    @task.bash
    def dbt_debug_stg() -> str:
        return "cd /opt/jobpulse/dbt && dbt debug --connection --target stg"

    @task.bash
    def dbt_debug_dwh() -> str:
        return "cd /opt/jobpulse/dbt && dbt debug --connection --target dwh"

    postgres_reachable() >> spark_job() >> [dbt_debug_stg(), dbt_debug_dwh()]


infra_smoke_test()