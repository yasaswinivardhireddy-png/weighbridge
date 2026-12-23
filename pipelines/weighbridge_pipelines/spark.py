"""Spark sessions for the lakehouse. The same jobs run on Google Cloud and on a laptop; only the catalog differs."""

import os

from pyspark.sql import SparkSession

CATALOG = "lake"


def session(name: str, **settings: str) -> SparkSession:
    """Creates a session with an Iceberg catalog called ``lake``.

    On Google Cloud, ``LAKE_WAREHOUSE`` is a gs:// path and tables are registered in BigLake's Iceberg REST catalog, so
    BigQuery reads the same files. Anywhere else the catalog is a local directory.
    """
    warehouse = os.environ.get("LAKE_WAREHOUSE", "warehouse")
    prefix = f"spark.sql.catalog.{CATALOG}"
    config = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.warehouse": warehouse,
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.defaultCatalog": CATALOG,
    }
    if warehouse.startswith("gs://"):
        config |= {
            f"{prefix}.type": "rest",
            f"{prefix}.uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
            f"{prefix}.header.x-goog-user-project": os.environ["GCP_PROJECT"],
            f"{prefix}.rest.auth.type": "org.apache.iceberg.gcp.auth.GoogleAuthManager",
            f"{prefix}.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
            f"{prefix}.rest-metrics-reporting-enabled": "false",
        }
    else:
        config[f"{prefix}.type"] = "hadoop"

    builder = SparkSession.builder.appName(name)
    for key, value in (config | settings).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
