"""Stores N point-of-sale events for 27 November 2026, through the same code as the stream. Used by the DAG test."""

import sys

from conftest import event, messages
from weighbridge_pipelines import ingest_sales
from weighbridge_pipelines.spark import session

spark = session("seed")
ingest_sales.create_tables(spark)
payloads = [event(i) for i in range(int(sys.argv[1]))]
ingest_sales.store(ingest_sales.parse(messages(spark, payloads)), 0)
spark.stop()
