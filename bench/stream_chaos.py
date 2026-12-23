"""Kills the ingest job over and over while it works, then checks that every sale arrived exactly once.

Needs Kafka on localhost:9092 and Linux, because it sends SIGKILL to the whole process group, Spark's JVM included.

    python bench/stream_chaos.py --events 1000000 --kills 5
"""

import argparse
import json
import os
import random
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "pipelines"))
PACKAGES = ("org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.11.0,"
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5")


def produce(spark, topic: str, events: int, duplicates: int, broken: int) -> None:
    """Sends the events in random order, some of them twice, as a producer does when it retries."""
    jvm = spark._jvm
    properties = jvm.java.util.Properties()
    properties.put("bootstrap.servers", "localhost:9092")
    admin = jvm.org.apache.kafka.clients.admin.AdminClient.create(properties)
    new_topic = jvm.org.apache.kafka.clients.admin.NewTopic(topic, 6, spark.sparkContext._gateway.jvm.Short.parseShort("1"))
    admin.createTopics(jvm.java.util.Collections.singleton(new_topic)).all().get()
    admin.close()
    sales = spark.range(events).selectExpr("""to_json(named_struct(
        'event_id', concat('e', id),
        'sale_ts', timestampadd(SECOND, id % 604800, TIMESTAMP '2026-11-21 00:00:00'),
        'store_id', 1 + pmod(hash(id), 500), 'item_id', 1 + pmod(hash(id, 1), 20000),
        'channel', element_at(array('store', 'pickup', 'delivery'), 1 + CAST(id % 3 AS INT)),
        'quantity', 1 + id % 4, 'net_amount', CAST((100 + pmod(hash(id, 2), 9900)) / 100 AS DECIMAL(18, 2)))) AS value""")
    again = sales.limit(duplicates)
    bad = spark.range(broken).selectExpr("concat('{\"event_id\": \"broken-', id, '\"') AS value")
    (sales.union(again).union(bad).orderBy("value").selectExpr("CAST(value AS STRING)", "CAST(hash(value) AS STRING) AS key")
     .write.format("kafka").option("kafka.bootstrap.servers", "localhost:9092").option("topic", topic).save())


def ingest(topic: str, checkpoint: str, *extra: str) -> subprocess.Popen:
    command = [sys.executable, "-m", "weighbridge_pipelines.ingest_sales", "--topic", topic, "--checkpoint", checkpoint,
               *extra]
    with open(Path(checkpoint).parent / "ingest.log", "a", encoding="utf-8") as log:
        return subprocess.Popen(command, cwd=ROOT / "pipelines", stdout=log, stderr=log, start_new_session=True)


def commits(checkpoint: str) -> int:
    folder = Path(checkpoint) / "commits"
    return sum(1 for file in folder.iterdir() if file.name.isdigit()) if folder.exists() else 0


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=1_000_000)
    parser.add_argument("--duplicates", type=int, default=20_000)
    parser.add_argument("--broken", type=int, default=50)
    parser.add_argument("--kills", type=int, default=5)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--out", default="results/stream.json")
    args = parser.parse_args()
    random.seed(args.seed)

    work = Path(tempfile.mkdtemp(prefix="stream-"))
    os.environ["LAKE_WAREHOUSE"] = (work / "warehouse").as_uri()
    os.environ["PYSPARK_SUBMIT_ARGS"] = f"--master local[*] --driver-memory 4g --packages {PACKAGES} pyspark-shell"
    from weighbridge_pipelines.ingest_sales import QUARANTINE, RAW
    from weighbridge_pipelines.spark import session

    spark = session("produce", **{"spark.ui.enabled": "false"})
    topic = f"pos-sales-{int(time.time())}"
    produce(spark, topic, args.events, args.duplicates, args.broken)
    spark.stop()

    checkpoint = str(work / "checkpoint")
    started = time.time()
    stopped_at = []
    for _ in range(args.kills):
        job = ingest(topic, checkpoint, "--interval", "0 seconds", "--batch-size", str(args.events // 25))
        before = commits(checkpoint)
        deadline = time.time() + 240
        while commits(checkpoint) == before:  # Wait until it works again, then hit it at a random moment.
            if job.poll() is not None or time.time() > deadline:
                raise SystemExit((work / "ingest.log").read_text(encoding="utf-8")[-4000:])
            time.sleep(0.1)
        time.sleep(random.uniform(0.2, 5))
        os.killpg(job.pid, signal.SIGKILL)
        job.wait()
        stopped_at.append(commits(checkpoint))
        print(f"killed after {stopped_at[-1]} batches", flush=True)
    last = ingest(topic, checkpoint, "--until-caught-up", "--batch-size", str(args.events // 25))
    if last.wait() != 0:
        raise SystemExit((work / "ingest.log").read_text(encoding="utf-8")[-4000:])
    seconds = time.time() - started

    spark = session("verify", **{"spark.ui.enabled": "false"})
    stored = spark.sql(f"SELECT COUNT(*) AS n, COUNT(DISTINCT event_id) AS ids, SUM(net_amount) AS revenue FROM {RAW}").first()
    expected = spark.range(args.events).selectExpr(
        "SUM(CAST((100 + pmod(hash(id, 2), 9900)) / 100 AS DECIMAL(18, 2))) AS revenue").first()
    result = {
        "events": args.events, "sent_twice": args.duplicates, "broken": args.broken, "kills": args.kills,
        "batches_done_at_each_kill": stopped_at, "stored": stored.n, "missing": args.events - stored.ids,
        "duplicated": stored.n - stored.ids, "revenue_difference": str(stored.revenue - expected.revenue),
        "quarantined": spark.table(QUARANTINE).count(), "seconds": round(seconds),
    }
    spark.stop()
    print(json.dumps(result, indent=2))
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(result, indent=2), encoding="utf-8")
    exact = result["missing"] == 0 and result["duplicated"] == 0 and stored.revenue == expected.revenue
    if not exact or result["quarantined"] != args.broken:
        raise SystemExit("the table does not match what was sent")


if __name__ == "__main__":
    main()
