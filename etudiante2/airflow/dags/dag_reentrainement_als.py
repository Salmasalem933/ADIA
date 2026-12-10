"""Reentrainement ALS sur Silver, recommandations par humeur, ecriture dans Gold."""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

from utils_alert import alert_failure

SPARK_DIR = os.getenv("SPARK_JOBS_DIR", "/opt/airflow/spark")

default_args = {
    "owner": "etudiante2",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": alert_failure,
}

with DAG(
    dag_id="dag_reentrainement_als",
    description="ALS + re-classement humeur -> Gold (reco_par_mood, films_populaires, stats_genres)",
    schedule="0 2 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={"rank": 10, "max_iter": 10, "reg_param": 0.1, "alpha": 0.5},
    tags=["moodflix", "als", "gold"],
) as dag:
    train_als = BashOperator(
        task_id="train_als_and_mood_rerank",
        bash_command=(
            f"cd {SPARK_DIR} && python 07_als_reco_gold.py"
            " --rank {{ params.rank }} --max-iter {{ params.max_iter }}"
            " --reg-param {{ params.reg_param }} --alpha {{ params.alpha }}"
        ),
    )
    gold_tables = BashOperator(
        task_id="gold_films_populaires_stats_genres",
        bash_command=f"cd {SPARK_DIR} && python 05_gold_tables.py",
    )
    train_als >> gold_tables
