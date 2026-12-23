"""Tests for the DAGs. The last one really runs the nightly DAG: Spark works locally instead of on Dataproc, and the
BigQuery emulator takes the place of BigQuery. Everything in between is the code that runs on Cloud Composer.
"""

import datetime as dt
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

import pytest

DAGS = Path(__file__).parent.parent
PIPELINES = DAGS.parent / "pipelines"
sys.path.insert(0, str(DAGS))

from airflow.models.dagbag import DagBag  # noqa: E402
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator, BigQueryInsertJobOperator  # noqa: E402
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator  # noqa: E402

DAY = dt.datetime(2026, 11, 27, tzinfo=dt.UTC)
EMULATOR = os.environ.get("BIGQUERY_HOST", "")


@pytest.fixture(scope="session")
def dags():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert not bag.import_errors
    return bag.dags


def test_all_dags_load(dags):
    assert set(dags) == {"retail_sales_daily", "lake_maintenance"}


def test_the_copy_waits_for_the_checks_in_the_lake(dags):
    dag = dags["retail_sales_daily"]
    assert [task.task_id for task in dag.topological_sort()] == ["publish_in_lake", "copy_to_bigquery", "compare_with_lake"]


def test_every_dag_is_safe_to_operate(dags):
    for dag in dags.values():
        assert dag.max_active_runs == 1 and not dag.catchup, "two runs must not rewrite the same day at once"
        for task in dag.tasks:
            assert task.owner == "data-platform"
            assert task.retries > 0 or task.task_id == "compare_with_lake"


def test_only_a_clear_saving_rewrites_the_table(dags):
    from lake_maintenance import WORTHWHILE, saving
    assert saving({"bytesNow": 100, "bytesAdvised": 60}) >= WORTHWHILE
    assert saving({"bytesNow": 100, "bytesAdvised": 95}) < WORTHWHILE
    assert saving({"bytesNow": 0, "bytesAdvised": 0}) < WORTHWHILE


def bigquery(sql: str) -> list[list]:
    request = urllib.request.Request(f"{EMULATOR}/bigquery/v2/projects/demo/queries",
                                     json.dumps({"query": sql, "useLegacySql": False}).encode(),
                                     {"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return [[cell["v"] for cell in row["f"]] for row in json.load(response).get("rows", [])]
    except urllib.error.HTTPError as e:
        raise AssertionError(f"{e.read().decode()}\n{sql[:500]}") from e


@pytest.mark.skipif(not EMULATOR or "SPARK_PYTHON" not in os.environ, reason="needs BIGQUERY_HOST and SPARK_PYTHON")
def test_the_nightly_run_end_to_end(dags, tmp_path, monkeypatch):
    environment = os.environ | {"LAKE_WAREHOUSE": (tmp_path / "warehouse").as_uri(), "PYTHONPATH": str(PIPELINES)}
    spark_python = os.environ["SPARK_PYTHON"]

    def spark(code_or_module: list[str]) -> str:
        done = subprocess.run([spark_python, *code_or_module], env=environment, cwd=PIPELINES, capture_output=True, text=True)
        assert done.returncode == 0, done.stderr[-3000:]
        return done.stdout

    def run_batch(self, context):
        assert re.fullmatch(r"[a-z0-9][a-z0-9-]{2,61}[a-z0-9]", self.batch_id), "Dataproc would refuse this id"
        job = self.batch["pyspark_batch"]
        module = Path(job["main_python_file_uri"]).stem
        spark(["-m", f"weighbridge_pipelines.{module}", *job["args"]])
        # On Google Cloud, BigQuery sees the lake through BigLake. The emulator cannot, so it gets a copy.
        rows = json.loads(spark(["tests/lake_rows.py", "lake.retail.sales"]).splitlines()[-1])
        values = ", ".join(
            f"('{r['event_id']}', DATE '{r['sale_date']}', TIMESTAMP '{r['sale_ts']}', {r['store_id']}, {r['item_id']}, "
            f"'{r['channel']}', {r['quantity']}, NUMERIC '{r['net_amount']}', NULL)" for r in rows)
        bigquery("DROP TABLE IF EXISTS lake_retail.sales")
        bigquery(f"CREATE TABLE lake_retail.sales AS SELECT * FROM UNNEST(ARRAY<STRUCT<{COLUMNS}>>[{values}])")

    def run_query(sql: str) -> list[list]:
        return bigquery(re.sub(r"`[^`]+\.retail\.sales`", "lake_retail.sales", sql))

    def copy(self, context):
        run_query(self.configuration["query"]["query"])

    def check(self, context):
        row = run_query(self.sql)[0]
        assert all(value == "true" for value in row), f"the check failed with {row}"

    monkeypatch.setattr(DataprocCreateBatchOperator, "execute", run_batch)
    monkeypatch.setattr(BigQueryInsertJobOperator, "execute", copy)
    monkeypatch.setattr(BigQueryCheckOperator, "execute", check)

    create_dataset("lake_retail")
    bigquery("DROP TABLE IF EXISTS retail.sales")
    bigquery(f"CREATE TABLE retail.sales ({COLUMNS})")
    bigquery("INSERT INTO retail.sales (event_id, sale_date, net_amount) VALUES "
             "('stale', DATE '2026-11-27', NUMERIC '1'), ('other-day', DATE '2026-11-26', NUMERIC '1')")
    spark(["tests/seed_raw.py", "40"])

    dag = dags["retail_sales_daily"]
    for task in dag.tasks:
        task.retries = 0  # A failure should fail the test now, not after the retries.
    for lines in (40, 40):  # The second run proves that a rerun changes nothing.
        run = dag.test(logical_date=DAY)
        assert run.state == "success"
        assert bigquery("SELECT COUNT(*), COUNT(DISTINCT event_id) FROM retail.sales WHERE sale_date = '2026-11-27'") == [
            [str(lines), str(lines)]]
        assert bigquery("SELECT event_id FROM retail.sales WHERE sale_date = '2026-11-26'") == [["other-day"]]


COLUMNS = ("event_id STRING, sale_date DATE, sale_ts TIMESTAMP, store_id INT64, item_id INT64, channel STRING, "
           "quantity INT64, net_amount NUMERIC, loyalty_email STRING")


def create_dataset(name: str) -> None:
    body = json.dumps({"datasetReference": {"projectId": "demo", "datasetId": name}}).encode()
    request = urllib.request.Request(f"{EMULATOR}/bigquery/v2/projects/demo/datasets", body, {"Content-Type": "application/json"})
    try:
        urllib.request.urlopen(request, timeout=30).close()
    except urllib.error.HTTPError as e:
        if e.code != 409:
            raise
