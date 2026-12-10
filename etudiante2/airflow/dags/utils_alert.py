"""Alerte en cas d'echec d'une tache : log Airflow + fichier reports/alerts.log."""
import logging
import os
import time
from pathlib import Path

log = logging.getLogger("airflow.task")


def alert_failure(context):
    ti = context["task_instance"]
    msg = f"[ALERTE] DAG={ti.dag_id} tache={ti.task_id} run={context.get('run_id')} etat=ECHEC"
    log.error(msg)
    report_dir = Path(os.getenv("REPORT_DIR", "/opt/airflow/reports"))
    report_dir.mkdir(parents=True, exist_ok=True)
    with open(report_dir / "alerts.log", "a", encoding="utf-8") as f:
        f.write(time.strftime("%Y-%m-%d %H:%M:%S ") + msg + "\n")
