"""
silver_stocks.py
────────────────
PySpark job: Bronze → Silver for stock prices
  - Cast types, sort, drop nulls
  - Compute: daily return %, SMA-20, SMA-50, rolling volatility (20d)
  - Write to s3://silver/stocks/ partitioned by ticker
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
    .appName("silver_stocks")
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
bronze_path = f"s3a://bronze/stocks/execution_date={execution_date}/stocks_raw.parquet"
df = spark.read.parquet(bronze_path)
print(f"Bronze stock rows: {df.count()}")

# ── Clean ─────────────────────────────────────────────────────────────────────
df = (
    df
    .dropna(subset=["ticker", "date", "adjusted_close"])
    .withColumn("date",           F.to_date("date"))
    .withColumn("open",           F.col("open").cast("double"))
    .withColumn("high",           F.col("high").cast("double"))
    .withColumn("low",            F.col("low").cast("double"))
    .withColumn("close",          F.col("close").cast("double"))
    .withColumn("adjusted_close", F.col("adjusted_close").cast("double"))
    .withColumn("volume",         F.col("volume").cast("long"))
    .dropDuplicates(["ticker", "date"])
)

# ── Technical Indicators ──────────────────────────────────────────────────────
w_ticker = Window.partitionBy("ticker").orderBy("date")

# Daily return %
df = df.withColumn("prev_close", F.lag("adjusted_close", 1).over(w_ticker))
df = df.withColumn(
    "daily_return_pct",
    F.when(
        F.col("prev_close").isNotNull() & (F.col("prev_close") != 0),
        F.round(
            (F.col("adjusted_close") - F.col("prev_close")) / F.col("prev_close") * 100,
            4,
        ),
    )
).drop("prev_close")

# SMA-20 and SMA-50 (simple moving averages on adjusted close)
w20 = w_ticker.rowsBetween(-19, 0)
w50 = w_ticker.rowsBetween(-49, 0)

df = (
    df
    .withColumn("sma_20", F.round(F.avg("adjusted_close").over(w20), 4))
    .withColumn("sma_50", F.round(F.avg("adjusted_close").over(w50), 4))
)

# 20-day rolling volatility (std dev of daily returns)
df = df.withColumn(
    "volatility_20d",
    F.round(F.stddev("daily_return_pct").over(w20), 4),
)

# Monthly avg return (used later for scatter join)
df = df.withColumn("month_start", F.date_trunc("month", F.col("date")))

monthly_avg = (
    df
    .groupBy("ticker", "month_start")
    .agg(F.round(F.avg("daily_return_pct"), 4).alias("avg_monthly_return"))
)

df = df.join(monthly_avg, on=["ticker", "month_start"], how="left")

# ── Write Silver ──────────────────────────────────────────────────────────────
silver_path = "s3a://silver/stocks/"
(
    df
    .repartition("ticker")
    .write
    .mode("overwrite")
    .partitionBy("ticker")
    .parquet(silver_path)
)

print(f"Silver stocks written to {silver_path}")
df.orderBy("ticker", "date").show(5)
spark.stop()
