"""The 12 STG dimensions that come from data (skill and role are loaded by their own jobs).

Each function takes the cleaned OBT and returns {dimension table: DataFrame with the distinct cleaned values}.
STG has NO surrogate keys and no Unknown rows: the DWH makes the keys (date_key and program_key from the data).
A row whose natural columns are all NULL is not loaded: the fact points such a value at the Unknown row of the DWH.
"""
from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import config, postgres_sql


def _distinct(df, columns):
    has_value = reduce(lambda a, b: a | b, [F.col(c).isNotNull() for c in columns])
    return df.select(*columns).where(has_value).distinct()


def job_dimensions(jobs: DataFrame) -> dict:
    job_id = F.regexp_extract("link", r"/(?:jobs/p|internship)/([^/\-]+)", 1)
    dim_job = (jobs.where(F.col("link").isNotNull())
                   .select("title", "link", "job_categories", "skills", "description", "responsibilities", "requirements")
                   .dropDuplicates(["link"])
                   .withColumn("job_id", F.when(job_id != "", job_id)))

    # "Egypt | Cairo | Maadi": country | region | city.  Two parts: the second is both city and region.
    dim_location = (_distinct(jobs.withColumnRenamed("location", "full_location"), ["full_location"])
                    .withColumn("_p", F.split("full_location", r"\s*\|\s*"))
                    .withColumn("country", F.col("_p")[0])
                    .withColumn("region", F.when(F.size("_p") >= 2, F.col("_p")[1]))
                    .withColumn("city", F.when(F.size("_p") >= 3, F.col("_p")[2]).when(F.size("_p") == 2, F.col("_p")[1]))
                    .drop("_p"))

    dates = None
    for column in ("posted_at", "expires_at", "scraped_at"):
        one = jobs.select(F.to_date(column).alias("full_date")).where(F.col("full_date").isNotNull())
        dates = one if dates is None else dates.union(one)
    dim_date = (dates.distinct()
                .select("full_date",
                        F.year("full_date").cast("smallint").alias("year"),
                        F.month("full_date").cast("smallint").alias("month"),
                        F.dayofmonth("full_date").cast("smallint").alias("day")))

    return {
        "dim_job": dim_job,
        "dim_company": _distinct(jobs, ["company", "company_link", "logo"]),
        "dim_location": dim_location,
        "dim_applicant_level": _distinct(jobs.withColumn("exp_level", F.coalesce("career_level", "exp_level")),
                                         ["education_level", "exp_level", "experience_band"]),
        "dim_salary_terms": _distinct(jobs, ["salary_hidden", "salary_currency", "salary_period"]),
        "dim_work": _distinct(jobs, ["work_types", "workplace"]),
        "dim_date": dim_date,
    }


def university_dimensions(courses: DataFrame) -> dict:
    program_columns = ["program_code", "program_name", "program_total_credit_hours",
                       "program_total_credit_source", "program_compulsory_credits_computed"]
    programs = (courses.where(F.col("program_id").isNotNull()).groupBy("program_id")
                       .agg(*[F.max(c).alias(c) for c in program_columns],
                            *[F.countDistinct(c).alias("_v_" + c) for c in program_columns]))
    variants = programs.where(reduce(lambda a, b: a | b, [F.col("_v_" + c) > 1 for c in program_columns])).count()
    if variants:
        print(f"STG DIMS WARNING dim_program: {variants} program(s) have different values in different rows; the largest was kept.")
    dim_program = programs.select("program_id", *program_columns)

    return {
        "dim_university": _distinct(courses, ["university", "data_origin"]),
        "dim_faculty": _distinct(courses, ["faculty", "degree_level", "duration_years"]),
        "dim_program": dim_program,
        "dim_course": _distinct(courses, ["course_code", "course_name", "course_description", "description_source",
                                          "prerequisite_code", "code_prefix"]),
        "dim_term": _distinct(courses, ["year_level", "semester"]),
    }


def read_stg_table(spark, table):
    schema = config.settings()["schemas"]["stg"]
    return (spark.read.format("jdbc").options(**config.jdbc("stg")).option("dbtable", f"{schema}.{table}").load())


def load_dimension(df, table):
    """Replace the rows of one STG dimension and check the count. No key: the DWH makes it."""
    schema = config.settings()["schemas"]["stg"]
    name = f"{schema}.{table}"
    rows = df.cache().count()
    postgres_sql.truncate_table("stg", schema, table)
    columns = postgres_sql.table_columns("stg", schema, table)
    (df.select(*columns).coalesce(1).write.format("jdbc").options(**config.jdbc("stg")).option("dbtable", name)
       .option("batchsize", 1000).mode("append").save())
    in_table = postgres_sql.count_rows("stg", schema, table)
    if in_table != rows:
        raise RuntimeError(f"{name}: wrote {rows} rows but the table has {in_table}")
    print(f"STG DIMS {name}: OK rows={in_table}")
    df.unpersist()
    return in_table
