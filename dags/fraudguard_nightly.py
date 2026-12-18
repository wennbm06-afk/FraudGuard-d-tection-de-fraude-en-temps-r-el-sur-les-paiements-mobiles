"""DAG nocturne FraudGuard (couche batch, qui fait foi).

Silver (CDC + transactions) -> qualité Great Expectations (bloquante) -> features Gold ->
cube + réentraînement (promotion du champion si meilleur) -> scoring batch des périodes
closes (réconciliation) -> KPI -> export vers la base de service `analytics`.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PY = "cd /opt/fraudguard && python -m"

default_args = {
    "owner": "fraudguard",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

with DAG(
    dag_id="fraudguard_nightly",
    description="Recalcul batch Silver/Gold, qualité, ML et réconciliation",
    schedule="0 2 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["fraudguard", "batch"],
) as dag:
    silver_cdc = BashOperator(task_id="silver_cdc", bash_command=f"{PY} fraudguard.silver.cdc")
    silver_tx = BashOperator(
        task_id="silver_transactions",
        bash_command=f"{PY} fraudguard.silver.transactions --mode batch",
    )
    quality = BashOperator(task_id="quality_gx", bash_command=f"{PY} fraudguard.silver.quality")
    features = BashOperator(task_id="gold_features", bash_command=f"{PY} fraudguard.gold.features")
    cube = BashOperator(task_id="gold_cube", bash_command=f"{PY} fraudguard.gold.cube")
    train = BashOperator(
        task_id="ml_train",
        bash_command=f"{PY} fraudguard.ml.train --models lr,gbt --imbalance weights",
    )
    reconcile = BashOperator(
        task_id="reconcile_scores", bash_command=f"{PY} fraudguard.gold.reconcile --lag-days 1"
    )
    kpi = BashOperator(task_id="gold_kpi", bash_command=f"{PY} fraudguard.gold.kpi")
    serving = BashOperator(task_id="export_serving", bash_command=f"{PY} fraudguard.gold.serving")

    # Une seule tâche Spark à la fois (16 Go de RAM) : chaîne linéaire.
    silver_cdc >> silver_tx >> quality >> features >> cube >> train >> reconcile >> kpi >> serving
