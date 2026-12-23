"""Apply the gateway's layout advice to a lake table, and keep its files healthy.

Changing the partitioning of an Iceberg table only affects new files, so the existing ones are rewritten and sorted.
Queries keep reading the old files until the new ones are committed.

    spark-submit optimize_layout.py --table retail.sales --advice advice.json
"""

import argparse
import datetime as dt
import json
from pathlib import Path

from pyspark.sql import SparkSession

from weighbridge_pipelines.spark import session

GRANULARITY = {"DAY": "days", "MONTH": "months", "YEAR": "years"}


def partition_fields(spark: SparkSession, table: str) -> list[str]:
    """The current partition fields, written as in DDL: ``sale_date`` or ``months(sale_date)``."""
    iceberg = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, f"lake.{table}")
    fields = []
    for field in iceberg.spec().fields():
        column, transform = iceberg.schema().findColumnName(field.sourceId()), field.transform().toString()
        fields.append(column if transform == "identity" else f"{transform}s({column})")
    return fields


def apply_layout(spark: SparkSession, table: str, partition_by: str | None, granularity: str | None,
                 cluster_by: list[str], target_file_mb: int = 128) -> None:
    kind = dict(spark.table(f"lake.{table}").dtypes).get(partition_by or "")
    wanted = None
    if partition_by:
        wanted = partition_by if kind == "date" and granularity == "DAY" else f"{GRANULARITY[granularity]}({partition_by})"
    current = partition_fields(spark, table)
    for field in current:
        if field != wanted:
            spark.sql(f"ALTER TABLE lake.{table} DROP PARTITION FIELD {field}")
    if wanted and wanted not in current:
        spark.sql(f"ALTER TABLE lake.{table} ADD PARTITION FIELD {wanted}")
    if cluster_by:
        spark.sql(f"ALTER TABLE lake.{table} WRITE ORDERED BY {', '.join(cluster_by)}")
    order = ", ".join(f"{column} ASC NULLS LAST" for column in cluster_by)
    strategy = f"strategy => 'sort', sort_order => '{order}'," if cluster_by else ""
    spark.sql(f"""
        CALL lake.system.rewrite_data_files(table => '{table}', {strategy}
          options => map('rewrite-all', 'true', 'target-file-size-bytes', '{target_file_mb * 1024 * 1024}',
                         'partial-progress.enabled', 'false'))""")


def expire_snapshots(spark: SparkSession, table: str, keep: dt.timedelta) -> None:
    """Deletes files that only old versions of the table still use."""
    before = dt.datetime.now(dt.UTC) - keep
    spark.sql(f"CALL lake.system.expire_snapshots(table => '{table}', older_than => TIMESTAMP '{before:%Y-%m-%d %H:%M:%S}')")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--table", required=True)
    parser.add_argument("--advice", required=True, help="JSON from GET /v1/tables/{table}/layout, or a path to it")
    parser.add_argument("--keep-days", type=int, default=7)
    args = parser.parse_args()
    text = args.advice if args.advice.lstrip().startswith("{") else Path(args.advice).read_text(encoding="utf-8")
    advised = json.loads(text)["advised"]
    spark = session("optimize-layout")
    apply_layout(spark, args.table, advised["partitionBy"], advised["granularity"], advised["clusterBy"])
    expire_snapshots(spark, args.table, dt.timedelta(days=args.keep_days))


if __name__ == "__main__":
    main()
