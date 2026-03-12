"""
DAG: silver_transform
Schedule: Weekly Monday 08:00 UTC (after bronze_ingestion)
Purpose:  Trigger PySpark jobs to clean Bronze data → Silver layer
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

default_args = {
    "owner": "data-eng",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}

SPARK_MASTER = "spark://spark-master:7077"
SPARK_JOBS   = "/opt/spark_jobs"

with DAG(
    dag_id="silver_transform",
    default_args=default_args,
    description="PySpark Bronze → Silver cleaning & enrichment",
    schedule_interval="0 8 * * 1",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["silver", "pyspark"],
) as dag:

    # Wait for bronze ingestion to succeed first
    wait_for_bronze = ExternalTaskSensor(
        task_id="wait_for_bronze_ingestion",
        external_dag_id="bronze_ingestion",
        external_task_id=None,   # wait for entire DAG
        timeout=3600,
        poke_interval=60,
        mode="reschedule",
    )

    # Clean + enrich BLS data
    transform_bls = BashOperator(
        task_id="spark_transform_bls",
        bash_command=(
            f"spark-submit --master {SPARK_MASTER} "
            f"--packages org.apache.hadoop:hadoop-aws:3.3.4 "
            f"{SPARK_JOBS}/silver_bls.py "
            f"--execution-date {{{{ ds }}}}"
        ),
    )

    # Clean + compute technical indicators for stocks
    transform_stocks = BashOperator(
        task_id="spark_transform_stocks",
        bash_command=(
            f"spark-submit --master {SPARK_MASTER} "
            f"--packages org.apache.hadoop:hadoop-aws:3.3.4 "
            f"{SPARK_JOBS}/silver_stocks.py "
            f"--execution-date {{{{ ds }}}}"
        ),
    )

    wait_for_bronze >> [transform_bls, transform_stocks]
