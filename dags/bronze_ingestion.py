"""
DAG: bronze_ingestion
Schedule: Weekly on Monday 06:00 UTC
Purpose:  Pull raw data from BLS API and Alpha Vantage → store as Parquet in MinIO bronze bucket
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
import time
import boto3
import pandas as pd
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

# ── Config ────────────────────────────────────────────────────────────────────

TICKERS = ["SPY", "QQQ", "AAPL", "MSFT", "XLF"]   # extend as needed

# BLS series:  CPI-U, Unemployment Rate, PPI, Average Hourly Earnings
BLS_SERIES = {
    "CUUR0000SA0":  "CPI-U All Items",
    "LNS14000000":  "Unemployment Rate",
    "WPUFD49104":   "PPI Final Demand",
    "CES0500000003": "Avg Hourly Earnings",
}

BLS_API_KEY = "0ab0a728874c4c64ba2360677fb2260e"
ALPHA_VANTAGE_API_KEY = "EVYFPVL5W4HJEVM5"
MINIO_ENDPOINT      = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
BRONZE_BUCKET       = "bronze"

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# ── Helpers ───────────────────────────────────────────────────────────────────

def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
    )


def _upload_parquet(df: pd.DataFrame, s3_key: str):
    """Write DataFrame to MinIO as Parquet."""
    import io
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    buf.seek(0)
    _s3_client().put_object(Bucket=BRONZE_BUCKET, Key=s3_key, Body=buf.getvalue())
    print(f"Uploaded {len(df)} rows → s3://{BRONZE_BUCKET}/{s3_key}")


# ── Tasks ─────────────────────────────────────────────────────────────────────

def ingest_bls(**context):
    """
    Call BLS Public Data API v2.
    Pulls last 5 years for each series and stores raw JSON + Parquet.
    """
    execution_date = context["ds"]          # YYYY-MM-DD string
    end_year   = int(execution_date[:4])
    start_year = end_year - 5

    payload = {
        "seriesid":         list(BLS_SERIES.keys()),
        "startyear":        str(start_year),
        "endyear":          str(end_year),
        "registrationkey":  BLS_API_KEY,
        "catalog":          True,
        "calculations":     True,           # includes net/pct changes from BLS
        "annualaverage":    False,
    }

    resp = requests.post(
        "https://api.bls.gov/publicAPI/v2/timeseries/data/",
        json=payload,
        timeout=30,
    )
    resp.raise_for_status()
    data = resp.json()

    if data["status"] != "REQUEST_SUCCEEDED":
        raise ValueError(f"BLS API error: {data.get('message')}")

    rows = []
    for series in data["Results"]["series"]:
        sid   = series["seriesID"]
        label = BLS_SERIES.get(sid, sid)
        for obs in series["data"]:
            rows.append({
                "series_id":    sid,
                "series_label": label,
                "year":         int(obs["year"]),
                "period":       obs["period"],      # M01..M12
                "value":        float(obs["value"]) if obs["value"] not in ('-', '') else None,
                "footnotes":    str(obs.get("footnotes", "")),
                "ingested_at":  execution_date,
            })

    df = pd.DataFrame(rows)
    # Derive a proper date column (first day of the month)
    df["date"] = pd.to_datetime(
        df["year"].astype(str) + "-" + df["period"].str[1:] + "-01"
    )

    s3_key = f"bls/execution_date={execution_date}/bls_raw.parquet"
    _upload_parquet(df, s3_key)
    return s3_key


def ingest_stocks(**context):
    """
    Fetch daily adjusted OHLCV from Alpha Vantage for each ticker.
    Free tier: 25 req/day  →  5 tickers fits fine.
    """
    execution_date = context["ds"]

    all_frames = []
    for ticker in TICKERS:
        url = (
            "https://www.alphavantage.co/query"
            f"?function=TIME_SERIES_DAILY"
            f"&symbol={ticker}"
            f"&apikey={ALPHA_VANTAGE_API_KEY}"
        )
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        raw = resp.json()

        ts = raw.get("Time Series (Daily)", {})
        print(f"DEBUG {ticker}: keys={list(raw.keys())}, ts_length={len(ts)}")
        if not ts:
            print(f"WARNING: No data for {ticker} - full response: {str(raw)[:300]}")
            continue

        rows = []
        for date_str, ohlcv in ts.items():
            rows.append({
                "ticker":           ticker,
                "date":             date_str,
                "open":             float(ohlcv["1. open"]),
                "high":             float(ohlcv["2. high"]),
                "low":              float(ohlcv["3. low"]),
                "close":            float(ohlcv["4. close"]),
                "adjusted_close":   float(ohlcv["4. close"]),
                "volume":           int(ohlcv["5. volume"]),
            })

        df_ticker = pd.DataFrame(rows)
        df_ticker["date"] = pd.to_datetime(df_ticker["date"])
        all_frames.append(df_ticker)
        print(f"  {ticker}: {len(df_ticker)} rows")
        time.sleep(15) 
    df = pd.concat(all_frames, ignore_index=True)
    df["ingested_at"] = execution_date

    s3_key = f"stocks/execution_date={execution_date}/stocks_raw.parquet"
    _upload_parquet(df, s3_key)
    return s3_key


# ── DAG ───────────────────────────────────────────────────────────────────────

with DAG(
    dag_id="bronze_ingestion",
    default_args=default_args,
    description="Ingest BLS macro + stock prices into Bronze layer",
    schedule_interval="0 6 * * 1",   # every Monday 06:00 UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["bronze", "ingestion", "bls", "stocks"],
) as dag:

    t_bls = PythonOperator(
        task_id="ingest_bls_data",
        python_callable=ingest_bls,
    )

    t_stocks = PythonOperator(
        task_id="ingest_stock_prices",
        python_callable=ingest_stocks,
    )

    # Run in parallel — independent sources
    [t_bls, t_stocks]
