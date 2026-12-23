"""Move a Hive table to the lake without copying its files, and prove that nothing changed on the way.

Older Dataproc clusters keep sales history as Hive tables. Iceberg can adopt their Parquet files where they are, which
takes seconds instead of a full rewrite. The Hive table stays untouched until someone drops it.

    spark-submit migrate_hive.py --source legacy.sales_history --target retail.sales_history
"""

import argparse
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from weighbridge_pipelines.spark import session


class NotIdentical(Exception):
    """The tables differ, so the new one must not be used."""


def fingerprint(table: DataFrame, partition_column: str) -> dict:
    """Row count and an order-independent checksum of every value, by partition."""
    columns = sorted(table.columns)
    hashed = table.groupBy(F.col(partition_column).cast("string").alias("p")).agg(
        F.count("*").alias("rows"),
        F.sum(F.xxhash64(*columns).cast("decimal(38,0)")).alias("checksum"))
    return {row.p: (row.rows, row.checksum) for row in hashed.collect()}


def migrate(spark: SparkSession, source: str, target: str) -> int:
    hive = spark.table(f"spark_catalog.{source}")
    partition_columns = [column.name for column in spark.catalog.listColumns(f"spark_catalog.{source}") if column.isPartition]
    if len(partition_columns) != 1:
        raise ValueError(f"{source} has {len(partition_columns)} partition columns, and only one is supported")
    partition_column = partition_columns[0]
    fields = ", ".join(f"`{field.name}` {field.dataType.simpleString()}" for field in hive.schema)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{target.split('.')[0]}")
    spark.sql(f"""
        CREATE TABLE lake.{target} ({fields}) USING iceberg PARTITIONED BY (`{partition_column}`)
        TBLPROPERTIES ('format-version' = '2')""")
    spark.sql(f"CALL lake.system.add_files(table => '{target}', source_table => 'spark_catalog.{source}')")

    before = fingerprint(hive, partition_column)
    after = fingerprint(spark.table(f"lake.{target}"), partition_column)
    if before != after:
        different = sorted(key for key in before.keys() | after.keys() if before.get(key) != after.get(key))
        spark.sql(f"DROP TABLE lake.{target}")
        raise NotIdentical(f"{len(different)} partitions differ, starting with {different[:5]}")
    return sum(rows for rows, _ in after.values())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True)
    args = parser.parse_args()
    spark = session("migrate-hive", **{"spark.sql.catalogImplementation": "hive"})
    try:
        print(f"migrated {migrate(spark, args.source, args.target)} rows from {args.source} to {args.target}")
    except NotIdentical as e:
        sys.exit(f"{args.target} was dropped again. {e}")


if __name__ == "__main__":
    main()
