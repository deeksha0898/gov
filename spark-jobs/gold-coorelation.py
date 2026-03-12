"""
gold_correlation.py
────────────────────
PySpark job: Silver → Gold
  - Join monthly BLS macro values with monthly average stock returns
  - Write to Postgres gold_db.macro_stock_correlation (scatter-ready)
  - Also writes stock_prices and macro_indicators tables
"""

import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ── Args ──────────────────────────────────────────────────────────────────────
parser = argparse.ArgumentParser()
parser.add_argument("--execution-date", required=True)
args = parser.parse_args()

# ── Spark Session ─────────────────────────────────────────────────────────────
spark = (
    SparkSession.builder
    .appName("gold_correlation")
    .config("spark.hadoop.fs.s3a.endpoint",              "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key",            "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key",            "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access",     "true")
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

JDBC_URL  = "jdbc:postgresql://postgres:5432/gold_db"
JDBC_PROPS = {
    "user":   "airflow",
    "password": "airflow",
    "driver": "org.postgresql.Driver",
}

# ── Read Silver ───────────────────────────────────────────────────────────────
stocks = spark.read.parquet("s3a://silver/stocks/")
bls    = spark.read.parquet("s3a://silver/bls/")

# ── stock_prices → Postgres ───────────────────────────────────────────────────
stock_gold = stocks.select(
    "ticker", "date", "open", "high", "low", "close",
    "volume", "daily_return_pct", "sma_20", "sma_50",
)

(
    stock_gold
    .write
    .mode("append")
    .jdbc(JDBC_URL, "stock_prices", properties=JDBC_PROPS)
)
print(f"Wrote {stock_gold.count()} rows to stock_prices")

# ── macro_indicators → Postgres ───────────────────────────────────────────────
bls_gold = bls.select(
    "series_id", "series_label", "year", "period",
    "date", "value", "pct_change_yoy",
)

(
    bls_gold
    .write
    .mode("append")
    .jdbc(JDBC_URL, "macro_indicators", properties=JDBC_PROPS)
)
print(f"Wrote {bls_gold.count()} rows to macro_indicators")

# ── Scatter join: monthly macro ↔ avg monthly stock return ───────────────────
# Aggregate stocks to monthly
monthly_stocks = (
    stocks
    .select("ticker", "month_start", "avg_monthly_return")
    .dropDuplicates(["ticker", "month_start"])
)

# Aggregate BLS to monthly (already monthly; use date as month key)
monthly_bls = (
    bls
    .withColumn("month_start", F.date_trunc("month", F.col("date")))
    .select("series_id", "month_start", "value", "pct_change_yoy")
    .dropDuplicates(["series_id", "month_start"])
)

# Cross join tickers × macro series, then join values
scatter = (
    monthly_stocks
    .crossJoin(monthly_bls.select("series_id").distinct())
    .join(monthly_bls,  on=["series_id", "month_start"], how="inner")   # macro values
    .withColumnRenamed("value",         "macro_value")
    .withColumnRenamed("pct_change_yoy","macro_pct_yoy")
    .withColumnRenamed("month_start",   "date")
    .select(
        "ticker", "series_id", "date",
        "macro_value", "macro_pct_yoy",
        "avg_monthly_return",
    )
    .dropna()
    .orderBy("ticker", "series_id", "date")
)

print(f"Scatter correlation rows: {scatter.count()}")
scatter.show(10)

(
    scatter
    .write
    .mode("overwrite")
    .jdbc(JDBC_URL, "macro_stock_correlation", properties=JDBC_PROPS)
)
print("Gold correlation table written to Postgres ✓")
spark.stop()
