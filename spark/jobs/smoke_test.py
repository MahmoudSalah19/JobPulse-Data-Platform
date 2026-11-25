"""Infrastructure check (not a real job): can Spark (1) read from Postgres, (2) write to Postgres,
(3) read a CSV from the data folder, including the UTF-8 BOM and multi-line quoted fields?
Delete after Step 2 is working."""
from common import config
from common.session import get_spark

spark = get_spark("smoke_test")

# 1) Postgres -> Spark
wm = spark.read.format("jdbc").options(**config.jdbc("ods")).option("dbtable", "ops.watermark").load()
print("SMOKE read ops.watermark rows:", wm.count())

# 2) Spark -> Postgres (a tiny scratch table in schema ops)
(spark.createDataFrame([(1, "a"), (2, "b")], ["id", "txt"]).write.format("jdbc")
      .options(**config.jdbc("ods")).option("dbtable", "ops.smoke_test").mode("overwrite").save())
back = spark.read.format("jdbc").options(**config.jdbc("ods")).option("dbtable", "ops.smoke_test").load().count()
print("SMOKE wrote and read back rows:", back)
assert back == 2

# 3) CSV from the data folder (the worker container must see the same file)
path = config.landing_file("universities")
df = (spark.read.option("header", True).option("multiLine", True)
      .option("quote", '"').option("escape", '"').csv(path))
first_col = df.columns[0]
print("SMOKE universities file:", path)
print("SMOKE columns:", len(df.columns), "| first column repr:", repr(first_col))
print("SMOKE rows:", df.count())
assert "﻿" not in first_col, "BOM is still inside the first column name"

# do the executors (not only the driver) see the file too?
n = spark.sparkContext.parallelize([path], 1).map(lambda p: __import__("os").path.exists(p)).collect()[0]
print("SMOKE file visible from the worker:", n)
assert n
print("SMOKE OK")
spark.stop()
