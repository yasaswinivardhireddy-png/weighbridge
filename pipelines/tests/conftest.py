import datetime as dt
import json
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

PACKAGES = ("org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.11.0,"
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5")


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    root = tmp_path_factory.mktemp("lake")
    os.environ["LAKE_WAREHOUSE"] = (root / "warehouse").as_uri()
    from weighbridge_pipelines.spark import session
    settings = {
        "spark.master": "local[4]",
        "spark.ui.enabled": "false",
        "spark.sql.shuffle.partitions": "4",
        "spark.jars.packages": PACKAGES,
        "spark.sql.warehouse.dir": (root / "hive").as_uri(),
        "spark.driver.extraJavaOptions": f"-Dderby.system.home={(root / 'derby').as_posix()}",
    }
    if sys.platform != "win32":
        settings["spark.sql.catalogImplementation"] = "hive"
    # Extra settings for unusual machines, as JSON.
    settings |= json.loads(os.environ.get("SPARK_TEST_SETTINGS", "{}"))
    spark = session("tests", **settings)
    spark.sparkContext.setLogLevel("ERROR")
    yield spark
    spark.stop()


@pytest.fixture
def lake(spark):
    """Empty tables for every test."""
    from weighbridge_pipelines import ingest_sales, publish_sales
    for table in (ingest_sales.RAW, ingest_sales.QUARANTINE, publish_sales.SALES):
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    ingest_sales.create_tables(spark)
    return spark


def event(number: int, day: dt.date = dt.date(2026, 11, 27), **changes) -> str:
    """A valid point-of-sale event, as JSON."""
    fields = {"event_id": f"e{number}", "sale_ts": f"{day}T10:{number % 60:02d}:00Z", "store_id": number % 7 + 1,
              "item_id": number % 50 + 1, "channel": ("store", "pickup", "delivery")[number % 3], "quantity": 2,
              "net_amount": "19.90", "loyalty_email": None}
    return json.dumps(fields | changes)


def messages(spark, payloads, first_offset: int = 0):
    """A micro-batch with the columns that Spark's Kafka source has."""
    now = dt.datetime(2026, 11, 27, 12, 0)
    return spark.createDataFrame(
        [(payload.encode(), 0, first_offset + i, now) for i, payload in enumerate(payloads)],
        "value BINARY, partition INT, offset BIGINT, timestamp TIMESTAMP")
