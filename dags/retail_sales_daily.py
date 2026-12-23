"""Every night: publish yesterday's sales in the lake, copy them to BigQuery, and compare the two.

Each task can run again without harm. The Spark job replaces the day behind a branch, the MERGE replaces it in one
transaction, and the comparison only reads.
"""

from datetime import datetime, timedelta

from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator, BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.sdk import DAG

from spark_batches import LAKE_BUCKET, PROJECT, REGION, batch_id, short_hash, spark_batch

with DAG(
    dag_id="retail_sales_daily",
    description=__doc__.splitlines()[0],
    schedule="30 2 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    user_defined_macros={"lake": f"{PROJECT}.{LAKE_BUCKET}"},
    user_defined_filters={"short_hash": short_hash},
    default_args={
        "owner": "data-platform",
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    tags=["retail", "sales"],
) as dag:
    publish = DataprocCreateBatchOperator(
        task_id="publish_in_lake",
        project_id=PROJECT,
        region=REGION,
        batch_id=batch_id("publish-sales"),
        batch=spark_batch("publish_sales", "--date", "{{ ds }}"),
        execution_timeout=timedelta(hours=2),
    )
    copy = BigQueryInsertJobOperator(
        task_id="copy_to_bigquery",
        project_id=PROJECT,
        configuration={
            "query": {"query": "{% include 'sql/replace_day.sql' %}", "useLegacySql": False},
            "labels": {"app": "weighbridge", "dag": "retail_sales_daily"},
        },
        execution_timeout=timedelta(minutes=30),
    )
    compare = BigQueryCheckOperator(
        task_id="compare_with_lake",
        project_id=PROJECT,
        sql="sql/compare_day.sql",
        use_legacy_sql=False,
        retries=0,
    )
    publish >> copy >> compare
