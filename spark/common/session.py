from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    """The master URL, memory and driver host come from spark-submit (spark/bin/submit.sh)."""
    return SparkSession.builder.appName(app_name).getOrCreate()
