"""Prints a lake table as one line of JSON. Used by the DAG test."""

import json
import sys

from weighbridge_pipelines.spark import session

spark = session("read")
print(json.dumps([json.loads(row) for row in spark.table(sys.argv[1]).toJSON().collect()]))
spark.stop()
