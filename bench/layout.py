"""Measures on Spark what the gateway's advice and rewrites save: the same rows and the same 20 questions, four ways.

    python bench/layout.py --rows 50000000 --advice gateway/target/advice.json --rewritten gateway/target/rewritten

The queries in bench/queries are BigQuery SQL. sqlglot translates them to Spark SQL. Needs Linux, for /proc.
"""

import argparse
import datetime as dt
import json
import os
import re
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "pipelines"))
PACKAGES = "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.11.0"
FIRST_DAY, DAYS = dt.date(2025, 1, 1), 730
# For the tables with a partition per day. Scaled down with the data, so that a day has about five row groups; a day of 10
# million rows would fill about nine 128 MB blocks in BigQuery. With the default size, a day would be a single row group and
# sorting could not help. The unordered table keeps the default, which suits it best.
ROW_GROUP_BYTES = 1024 * 1024
HOLIDAYS = {dt.date(2025, 7, 4): "Independence Day", dt.date(2025, 11, 27): "Thanksgiving",
            dt.date(2025, 11, 28): "Black Friday", dt.date(2025, 12, 25): "Christmas",
            dt.date(2026, 7, 4): "Independence Day", dt.date(2026, 11, 26): "Thanksgiving",
            dt.date(2026, 11, 27): "Black Friday", dt.date(2026, 12, 25): "Christmas"}


def fiscal_year_start(year: int) -> dt.date:
    """The first Saturday on or after 29 January, as in bench/retail.sql."""
    day = dt.date(year, 1, 29)
    return day + dt.timedelta(days=(5 - day.weekday()) % 7)


def create_dimensions(spark) -> None:
    rows = []
    for day in (FIRST_DAY + dt.timedelta(days=i) for i in range(DAYS)):
        year = day.year if day >= fiscal_year_start(day.year) else day.year - 1
        rows.append((day, year, (day - fiscal_year_start(year)).days // 7 + 1, HOLIDAYS.get(day), day in HOLIDAYS))
    columns = "date DATE, fiscal_year BIGINT, fiscal_week BIGINT, holiday STRING, is_holiday BOOLEAN"
    spark.createDataFrame(rows, columns).writeTo("lake.retail.calendar").using("iceberg").createOrReplace()
    spark.range(1, 5001).selectExpr(
        "id AS store_id", "concat('Store ', id) AS store_name",
        "element_at(array('TX', 'FL', 'CA', 'NY', 'OH', 'GA'), 1 + CAST(id % 6 AS INT)) AS state",
        "element_at(array('South', 'South', 'West', 'North', 'North', 'South'), 1 + CAST(id % 6 AS INT)) AS region"
    ).writeTo("lake.retail.stores").using("iceberg").createOrReplace()
    spark.range(1, 200_001).selectExpr(
        "id AS item_id", "concat('Item ', id) AS item_name", "id % 80 + 1 AS dept_id", "concat('Brand ', id % 25) AS brand"
    ).writeTo("lake.retail.items").using("iceberg").createOrReplace()


def create_sales(spark, rows: int, files: int) -> None:
    """Rows arrive in no particular order. A few stores and items make most of the sales, as in real shops."""
    spark.range(0, rows, numPartitions=files).selectExpr("id", "pmod(xxhash64(id), 1000003) / 1000003D AS a",
                                                        "pmod(xxhash64(id, 1), 1000003) / 1000003D AS b",
                                                        "pmod(xxhash64(id, 2), 1000003) AS c").selectExpr(
        "id AS sale_id",
        f"date_add(DATE '{FIRST_DAY}', CAST(id % {DAYS} AS INT)) AS sale_date",
        f"timestampadd(SECOND, c % 86400, CAST(date_add(DATE '{FIRST_DAY}', CAST(id % {DAYS} AS INT)) AS TIMESTAMP)) AS sale_ts",
        "1 + CAST(floor(5000 * a * a * a) AS BIGINT) AS store_id",
        "1 + CAST(floor(200000 * b * b * b) AS BIGINT) AS item_id",
        "CAST(floor(200000 * b * b * b) AS BIGINT) % 80 + 1 AS dept_id",
        "element_at(array('store', 'pickup', 'delivery'), 1 + CAST(c % 3 AS INT)) AS channel",
        "1 + c % 5 AS quantity",
        "CAST((1 + c % 5) * (100 + c % 9900) / 100 AS DECIMAL(38, 9)) AS net_amount",
        "CASE WHEN c % 3 = 0 THEN concat('member', c % 500000, '@example.com') END AS loyalty_email"
    ).writeTo("lake.retail.sales_unordered").using("iceberg").tableProperty("format-version", "2").createOrReplace()


def copy(spark, name: str, partitioned: bool) -> None:
    partition = "PARTITIONED BY (sale_date)" if partitioned else ""
    spark.sql(f"""
        CREATE OR REPLACE TABLE lake.retail.sales_{name} USING iceberg {partition}
        TBLPROPERTIES ('format-version' = '2', 'write.parquet.row-group-size-bytes' = '{ROW_GROUP_BYTES}')
        AS SELECT * FROM lake.retail.sales_unordered""")


def bytes_read(spark) -> int:
    """Everything the kernel has handed to Spark's process. In local mode, that is the driver and all executors.

    Spark's and Hadoop's own counters look handier, but they miss the vectored reads that Parquet uses for most data.
    """
    process = spark._jvm.java.lang.ProcessHandle.current().pid()
    return int(re.search(r"rchar: (\d+)", Path(f"/proc/{process}/io").read_text(encoding="ascii")).group(1))


def run(spark, sql: str) -> tuple[int, float, list]:
    before, started = bytes_read(spark), time.time()
    rows = spark.sql(sql).collect()
    return bytes_read(spark) - before, time.time() - started, rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=50_000_000)
    parser.add_argument("--advice", required=True)
    parser.add_argument("--rewritten", required=True, help="folder with the queries as the gateway would run them")
    parser.add_argument("--out", default="results/layout.json")
    args = parser.parse_args()

    work = Path(tempfile.mkdtemp(prefix="layout-"))
    os.environ["LAKE_WAREHOUSE"] = (work / "warehouse").as_uri()
    if "PYSPARK_SUBMIT_ARGS" not in os.environ:
        os.environ["PYSPARK_SUBMIT_ARGS"] = f"--master local[*] --driver-memory 10g --packages {PACKAGES} pyspark-shell"
    import sqlglot

    from weighbridge_pipelines.optimize_layout import apply_layout
    from weighbridge_pipelines.spark import session

    spark = session("layout-benchmark", **{"spark.sql.shuffle.partitions": "64", "spark.ui.enabled": "false"})
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.retail")
    create_dimensions(spark)
    create_sales(spark, args.rows, files=max(16, args.rows // 2_000_000))
    copy(spark, "by_day", partitioned=True)
    copy(spark, "advised", partitioned=True)
    advised = json.loads(Path(args.advice).read_text(encoding="utf-8"))["advised"]
    apply_layout(spark, "retail.sales_advised", advised["partitionBy"], advised["granularity"], advised["clusterBy"])

    layouts = {"unordered": "no partitions, rows in random order", "by_day": "partitioned by sale_date",
               "advised": f"partitioned by {advised['partitionBy']}, sorted by {', '.join(advised['clusterBy'])}"}
    setups = {**{layout: layout for layout in layouts}, "advised_and_rewritten": "advised"}

    def spark_sql(folder: Path) -> dict[str, str]:
        return {file.stem: sqlglot.transpile(file.read_text(encoding="utf-8"), read="bigquery", write="spark")[0]
                for file in sorted(folder.glob("*.sql"))}

    queries, rewritten = spark_sql(ROOT / "bench" / "queries"), spark_sql(Path(args.rewritten))
    report = {"rows": args.rows, "layouts": layouts, "queries": {}, "total": {}}
    for name, sql in queries.items():
        answers = {}
        report["queries"][name] = {}
        for setup, layout in setups.items():
            text = rewritten[name] if setup == "advised_and_rewritten" else sql
            size, seconds, answers[setup] = run(spark, re.sub(r"\bretail\.sales\b", f"retail.sales_{layout}", text))
            report["queries"][name][setup] = {"mb": round(size / 1e6, 1), "seconds": round(seconds, 2)}
        if any(answer != answers["unordered"] for answer in answers.values()):
            raise SystemExit(f"{name} gives different answers")
        print(name, report["queries"][name], flush=True)
    for setup, layout in setups.items():
        table = spark.sql(f"""
            SELECT SUM(file_size_in_bytes) AS size, COUNT(*) AS files FROM lake.retail.sales_{layout}.files""").first()
        report["total"][setup] = {
            "gb_read": round(sum(q[setup]["mb"] for q in report["queries"].values()) / 1000, 2),
            "seconds": round(sum(q[setup]["seconds"] for q in report["queries"].values()), 1),
            "table_gb": round(table.size / 1e9, 2), "files": table.files}
    spark.stop()
    print(json.dumps(report["total"], indent=2))
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(report, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
