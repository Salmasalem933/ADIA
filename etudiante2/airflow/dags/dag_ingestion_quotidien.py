"""Ingestion + nettoyage Bronze -> Silver (Hudi) puis compaction des tables Hudi."""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

from utils_alert import alert_failure

SPARK_DIR = os.getenv("SPARK_JOBS_DIR", "/opt/airflow/spark")
SOURCE = os.getenv("SILVER_SOURCE", "csv")  # "bronze" quand MinIO/Kafka sont branches

default_args = {
    "owner": "etudiante2",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": alert_failure,
}

with DAG(
    dag_id="dag_ingestion_quotidien",
    description="Bronze -> Silver (Hudi ratings MoR, movies COW) + compaction",
    schedule="0 1 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["moodflix", "hudi", "silver"],
) as dag:
    silver_movies = BashOperator(
        task_id="bronze_to_silver_movies",
        bash_command=f"cd {SPARK_DIR} && python 01_silver_movies.py --source {SOURCE}",
    )
    silver_ratings = BashOperator(
        task_id="bronze_to_silver_ratings",
        bash_command=f"cd {SPARK_DIR} && python 02_silver_ratings.py --source {SOURCE}",
    )
    compaction = BashOperator(
        task_id="compaction_hudi",
        bash_command=f"cd {SPARK_DIR} && python 06_compaction.py",
    )
    silver_movies >> silver_ratings >> compaction
