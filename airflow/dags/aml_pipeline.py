"""Nightly batch path: ingest -> clean -> aggregate -> train -> retention."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

RUN = "cd /opt/project/jobs && PYTHONDONTWRITEBYTECODE=1 /opt/jobs-venv/bin/python "

with DAG(
    dag_id="aml_pipeline",
    description="Pipeline AML nocturne : ingestion Bronze, nettoyage Silver (+ Great Expectations), "
                "cube/features Gold, entraînement MLlib, rétention RGPD.",
    tags=["aml", "batch", "delta-lake"],
    start_date=datetime(2026, 12, 1, tzinfo=ZoneInfo("Africa/Casablanca")),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
) as dag:
    ingest = BashOperator(task_id="ingest", bash_command=RUN + "bronze_batch.py",
                          doc_md="Ingestion du CSV historique brut dans Bronze (Delta), sans transformation.")
    clean = BashOperator(task_id="clean", bash_command=RUN + "silver.py",
                         doc_md="Nettoyage/typage/pseudonymisation Bronze → Silver, contrôles Great Expectations, quarantaine.")
    aggregate = BashOperator(task_id="aggregate", bash_command=RUN + "gold.py",
                             doc_md="Features ML (fenêtres SQL) + cube analytique volume_pays → Gold.")
    train = BashOperator(task_id="train", bash_command=RUN + "train.py",
                         doc_md="Entraîne KMeans/RandomForest/GBT (MLflow), garde le meilleur, publie alertes + risque client.")
    retention = BashOperator(task_id="retention", bash_command=RUN + "retention.py",
                             doc_md="Purges RGPD par couche (Bronze 30 j, Silver 13 mois, Gold 26 mois) + OPTIMIZE Delta.")
    ingest >> clean >> aggregate >> train >> retention
