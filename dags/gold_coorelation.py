"""
DAG: gold_correlation
Schedule: Weekly Monday 10:00 UTC (after silver_transform)
Purpose:  Join Silver stock + macro data → Gold correlation table in Postgres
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
    dag_id="gold_correlation",
    default_args=default_args,
    description="Build macro↔stock scatter data in Gold/Postgres",
    schedule_interval="0 10 * * 1",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["gold", "pyspark", "correlation"],
) as dag:

    wait_for_silver = ExternalTaskSensor(
        task_id="wait_for_silver_transform",
        external_dag_id="silver_transform",
        external_task_id=None,
        timeout=3600,
        poke_interval=60,
        mode="reschedule",
    )

    build_gold = BashOperator(
        task_id="spark_build_gold_correlation",
        bash_command=(
            f"spark-submit --master {SPARK_MASTER} "
            f"--packages org.apache.hadoop:hadoop-aws:3.3.4,"
            f"org.postgresql:postgresql:42.6.0 "
            f"{SPARK_JOBS}/gold_correlation.py "
            f"--execution-date {{{{ ds }}}}"
        ),
    )

    wait_for_silver >> build_gold
