"""Build one day of the sales table that analysts query, and publish it only when the data passes its checks.

The day is written to a branch of the Iceberg table, checked there, and then moved to the main branch in one step, so
nobody ever sees a half-written or wrong day. Running the job again replaces the day, which is also how late events get
in.

    spark-submit publish_sales.py --date 2026-11-27
"""

import argparse
import datetime as dt
import sys

from pyspark.sql import SparkSession

from weighbridge_pipelines.spark import session

RAW = "lake.retail.sales_raw"
SALES = "lake.retail.sales"


class ChecksFailed(Exception):
    """The day has problems, and the published table was left as it was."""


def create_table(spark: SparkSession) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SALES} (
          event_id STRING, sale_date DATE, sale_ts TIMESTAMP, store_id BIGINT, item_id BIGINT, channel STRING,
          quantity INT, net_amount DECIMAL(18, 2), loyalty_email STRING)
        USING iceberg PARTITIONED BY (sale_date)
        TBLPROPERTIES ('format-version' = '2', 'write.distribution-mode' = 'range')""")
    spark.sql(f"ALTER TABLE {SALES} WRITE ORDERED BY store_id, item_id")


def checks(spark: SparkSession, day: dt.date, branch: str) -> dict[str, str]:
    """Compares the new day with its source. Returns the problems, by name."""
    table = f"{SALES}.branch_{branch}"
    row = spark.sql(f"""
        SELECT COUNT(*) AS lines, COUNT(DISTINCT event_id) AS events, COALESCE(SUM(net_amount), 0) AS revenue,
               COUNT_IF(store_id IS NULL OR item_id IS NULL) AS unknown,
               COUNT_IF(channel NOT IN ('store', 'pickup', 'delivery') OR channel IS NULL) AS channels,
               COUNT_IF(quantity > 0 AND net_amount < 0) AS negative
        FROM {table} WHERE sale_date = DATE '{day}'""").first()
    source = spark.sql(f"""
        SELECT COUNT(DISTINCT event_id) AS events, COALESCE(SUM(net_amount), 0) AS revenue
        FROM {RAW} WHERE sale_date = DATE '{day}'""").first()
    rules = {
        "empty": (row.lines == 0, "no sales at all"),
        "duplicates": (row.lines != row.events, f"{row.lines - row.events} duplicate events"),
        "missing": (row.events != source.events, f"{row.events} of {source.events} events"),
        "revenue": (row.revenue != source.revenue, f"{row.revenue} instead of {source.revenue}"),
        "references": (row.unknown > 0, f"{row.unknown} lines without a store or item"),
        "channel": (row.channels > 0, f"{row.channels} lines with an unknown channel"),
        "sign": (row.negative > 0, f"{row.negative} sales with a negative amount"),
    }
    return {name: message for name, (failed, message) in rules.items() if failed}


def publish(spark: SparkSession, day: dt.date) -> int:
    create_table(spark)
    branch = f"audit_{day:%Y%m%d}"
    if spark.sql(f"SELECT 1 FROM {SALES}.snapshots LIMIT 1").isEmpty():
        # A branch needs a snapshot to start from, and a new table has none.
        spark.sql(f"INSERT INTO {SALES} SELECT * FROM {SALES} WHERE FALSE")
    spark.sql(f"ALTER TABLE {SALES} CREATE OR REPLACE BRANCH {branch}")
    spark.sql(f"DELETE FROM {SALES}.branch_{branch} WHERE sale_date = DATE '{day}'")
    spark.sql(f"""
        INSERT INTO {SALES}.branch_{branch}
        SELECT event_id, sale_date, sale_ts, store_id, item_id, channel, quantity, net_amount, loyalty_email
        FROM {RAW} WHERE sale_date = DATE '{day}'""")
    problems = checks(spark, day, branch)
    if problems:
        raise ChecksFailed("; ".join(f"{name}: {message}" for name, message in problems.items()))
    spark.sql(f"CALL lake.system.fast_forward('{SALES.removeprefix('lake.')}', 'main', '{branch}')")
    spark.sql(f"ALTER TABLE {SALES} DROP BRANCH {branch}")
    return spark.table(SALES).where(f"sale_date = DATE '{day}'").count()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=dt.date.fromisoformat, required=True)
    args = parser.parse_args()
    spark = session("publish-sales")
    try:
        print(f"published {publish(spark, args.date)} lines for {args.date}")
    except ChecksFailed as e:
        sys.exit(f"{args.date} was not published. {e}")


if __name__ == "__main__":
    main()
