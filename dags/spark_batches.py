"""How the DAGs start a Spark job from pipelines/ as a serverless Dataproc batch."""

import os

PROJECT = os.environ.get("GCP_PROJECT", "demo")
REGION = os.environ.get("GCP_REGION", "us-central1")
CODE_BUCKET = os.environ.get("CODE_BUCKET", "demo-code")
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "demo-lake")

# Spark 4.0, Java 21 and Python 3.12: the versions that CI tests with.
RUNTIME = "3.0"


def spark_batch(module: str, *args: str) -> dict:
    """Configuration for ``DataprocCreateBatchOperator``. Arguments may contain Airflow templates."""
    environment = {"LAKE_WAREHOUSE": f"gs://{LAKE_BUCKET}", "GCP_PROJECT": PROJECT}
    return {
        "pyspark_batch": {
            "main_python_file_uri": f"gs://{CODE_BUCKET}/pipelines/weighbridge_pipelines/{module}.py",
            "python_file_uris": [f"gs://{CODE_BUCKET}/pipelines/weighbridge_pipelines.zip"],
            "args": list(args),
        },
        "labels": {"app": "weighbridge", "job": module.replace("_", "-")},
        "runtime_config": {
            "version": RUNTIME,
            "properties": {f"spark.dataproc.driverEnv.{name}": value for name, value in environment.items()}
            | {f"spark.executorEnv.{name}": value for name, value in environment.items()},
        },
        "environment_config": {"execution_config": {
            "service_account": f"pipelines@{PROJECT}.iam.gserviceaccount.com",
            "subnetwork_uri": os.environ.get("SUBNETWORK", "default"),
            "ttl": {"seconds": 4 * 3600},
        }},
    }
