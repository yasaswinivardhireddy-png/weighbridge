"""Every Sunday: ask the gateway how the sales table should be laid out, and rewrite it when that pays off."""

import os
from datetime import datetime, timedelta

from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.sdk import DAG, task

from spark_batches import PROJECT, REGION, batch_id, short_hash, spark_batch

TABLE = "retail.sales"
WORTHWHILE = 0.2


def saving(advice: dict) -> float:
    """The share of bytes that the advised layout would save."""
    return 1 - advice["bytesAdvised"] / advice["bytesNow"] if advice["bytesNow"] else 0.0


with DAG(
    dag_id="lake_maintenance",
    description=__doc__,
    schedule="0 5 * * 0",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    user_defined_filters={"short_hash": short_hash},
    default_args={"owner": "data-platform", "retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["maintenance"],
) as dag:

    @task
    def fetch_advice() -> dict:
        import requests
        from google.auth.transport.requests import Request
        from google.oauth2.id_token import fetch_id_token

        gateway = os.environ["GATEWAY_URL"]
        response = requests.get(f"{gateway}/v1/tables/{TABLE}/layout", params={"days": 30}, timeout=60,
                                headers={"Authorization": f"Bearer {fetch_id_token(Request(), gateway)}"})
        response.raise_for_status()
        return response.json()

    @task.short_circuit
    def is_worthwhile(advice: dict) -> bool:
        return saving(advice) >= WORTHWHILE

    advice = fetch_advice()
    is_worthwhile(advice) >> DataprocCreateBatchOperator(
        task_id="rewrite_table",
        project_id=PROJECT,
        region=REGION,
        batch_id=batch_id("optimize-layout"),
        batch=spark_batch("optimize_layout", "--table", TABLE,
                          "--advice", "{{ ti.xcom_pull(task_ids='fetch_advice') | tojson }}"),
        execution_timeout=timedelta(hours=6),
    )
