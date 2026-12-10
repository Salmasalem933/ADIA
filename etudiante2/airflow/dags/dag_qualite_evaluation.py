"""Controles de qualite (nulls, doublons, notes hors 0.5-5), metriques et alerte en cas d'echec."""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

from utils_alert import alert_failure

SPARK_DIR = os.getenv("SPARK_JOBS_DIR", "/opt/airflow/spark")

default_args = {
    "owner": "etudiante2",
    "retries": 0,  # un controle qualite qui echoue ne doit pas etre rejoue en boucle
    "on_failure_callback": alert_failure,
}

with DAG(
    dag_id="dag_qualite_evaluation",
    description="Qualite des donnees Silver + verification de la RMSE + ecriture des metriques",
    schedule="0 3 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["moodflix", "qualite"],
) as dag:
    quality = BashOperator(
        task_id="controles_qualite_et_metriques",
        bash_command=f"cd {SPARK_DIR} && python 08_quality_checks.py",
    )
    summary = BashOperator(
        task_id="rapport_disponible",
        bash_command="ls -t /opt/airflow/reports/quality_*.json | head -1",
    )
    quality >> summary
