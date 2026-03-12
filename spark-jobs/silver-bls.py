"""
silver_bls.py
─────────────
PySpark job: Bronze → Silver for BLS macro data
  - Cast types, drop nulls
  - Compute Year-over-Year % change per series
  - Write to s3://silver/bls/ as partitioned Parquet
"""

import argparse
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# ── Args ──────────────────────────────────────────────────────────────────────
parser = argparse.ArgumentParser()
parser.add_argument("--execution-date", required=True)
args = parser.parse_args()
execution_date = args.execution_date

# ── Spark Session ─────────────────────────────────────────────────────────────
spark = (
    SparkSession.builder
    .appName("silver_bls")
    .config("spark.hadoop.fs.s3a.endpoint",              "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key",            "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key",            "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access",     "true")
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# ── Read Bronze ───────────────────────────────────────────────────────────────
bronze_path = f"s3a://bronze/bls/execution_date={execution_date}/bls_raw.parquet"
df = spark.read.parquet(bronze_path)

print(f"Bronze BLS rows: {df.count()}")

# ── Clean ─────────────────────────────────────────────────────────────────────
df = (
    df
    .dropna(subset=["series_id", "date", "value"])
    .filter(F.col("period").rlike("^M(0[1-9]|1[0-2])$"))   # keep monthly only
    .withColumn("date",  F.to_date("date"))
    .withColumn("value", F.col("value").cast("double"))
    .dropDuplicates(["series_id", "date"])
)

# ── YoY % Change ──────────────────────────────────────────────────────────────
w = Window.partitionBy("series_id").orderBy("date")

df = df.withColumn("prev_year_value",
                   F.lag("value", 12).over(w))          # 12 months back

df = df.withColumn(
    "pct_change_yoy",
    F.when(
        F.col("prev_year_value").isNotNull() & (F.col("prev_year_value") != 0),
        F.round(
            (F.col("value") - F.col("prev_year_value")) / F.col("prev_year_value") * 100,
            4,
        ),
    )
).drop("prev_year_value")

# ── MoM % Change ─────────────────────────────────────────────────────────────
df = df.withColumn("prev_month_value", F.lag("value", 1).over(w))

df = df.withColumn(
    "pct_change_mom",
    F.when(
        F.col("prev_month_value").isNotNull() & (F.col("prev_month_value") != 0),
        F.round(
            (F.col("value") - F.col("prev_month_value")) / F.col("prev_month_value") * 100,
            4,
        ),
    )
).drop("prev_month_value")

# ── Write Silver ──────────────────────────────────────────────────────────────
silver_path = "s3a://silver/bls/"
(
    df
    .repartition(4)
    .write
    .mode("overwrite")
    .partitionBy("series_id")
    .parquet(silver_path)
)

print(f"Silver BLS written to {silver_path}")
df.show(5)
spark.stop()
