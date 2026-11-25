"""Jobs file -> ods.obt_job (raw, all text).

--mode initial      empty the table, then load the whole main file (jobs_one_big_table.csv)   [built]
--mode incremental  add only the new per-run files, skipping links already loaded              [built later]
"""
import argparse

from common.load_file_into_ods_table import load_file_into_ods_table
from common.ods_tables import ODS_LOADS
from common.session import get_spark

parser = argparse.ArgumentParser()
parser.add_argument("--mode", choices=["initial", "incremental"], default="initial")
args = parser.parse_args()
if args.mode != "initial":
    raise SystemExit("--mode incremental is not built yet (it comes with the incremental_load DAG).")

spark = get_spark("load_jobs_to_ods")
table = "obt_job"
load_file_into_ods_table(spark, ODS_LOADS[table], table)
spark.stop()
