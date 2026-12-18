"""DAG hebdomadaire : OPTIMIZE + VACUUM des tables Delta (rétention 7 jours)."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="fraudguard_maintenance",
    description="Compactage et purge des tables Delta",
    schedule="0 4 * * 0",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "fraudguard", "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["fraudguard", "maintenance"],
) as dag:
    BashOperator(
        task_id="optimize_vacuum",
        bash_command=(
            "cd /opt/fraudguard && python -m fraudguard.gold.maintenance --retention-hours 168"
        ),
    )
