"""Stream point-of-sale events from Kafka into the raw table of the lake.

Delivery is exactly once end to end: Spark replays a batch after a crash, and the merge drops events that are already
stored. Events that cannot be read go to a quarantine table with the reason, instead of stopping the stream.

    spark-submit ingest_sales.py --topic pos-sales --checkpoint gs://bucket/checkpoints/sales
"""

import argparse
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DecimalType, IntegerType, LongType, StringType, StructField, StructType,
                               TimestampType)

from weighbridge_pipelines.spark import session

RAW = "lake.retail.sales_raw"
QUARANTINE = "lake.retail.sales_quarantine"

EVENT = StructType([
    StructField("event_id", StringType()),
    StructField("sale_ts", TimestampType()),
    StructField("store_id", LongType()),
    StructField("item_id", LongType()),
    StructField("channel", StringType()),
    StructField("quantity", IntegerType()),
    StructField("net_amount", DecimalType(18, 2)),
    StructField("loyalty_email", StringType()),
])


def create_tables(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.retail")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {RAW} (
          event_id STRING NOT NULL, sale_ts TIMESTAMP, sale_date DATE, store_id BIGINT, item_id BIGINT, channel STRING,
          quantity INT, net_amount DECIMAL(18, 2), loyalty_email STRING, received_at TIMESTAMP)
        USING iceberg PARTITIONED BY (sale_date)
        TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')""")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {QUARANTINE} (
          topic_partition INT, topic_offset BIGINT, payload STRING, reason STRING, received_at TIMESTAMP)
        USING iceberg TBLPROPERTIES ('format-version' = '2')""")


def parse(messages: DataFrame) -> DataFrame:
    """Adds the parsed columns and, for bad messages, the reason they were rejected."""
    parsed = messages.select(
        F.col("partition").alias("topic_partition"), F.col("offset").alias("topic_offset"),
        F.col("timestamp").alias("received_at"), F.col("value").cast("string").alias("payload")
    ).withColumn("event", F.from_json("payload", EVENT))
    reason = (F.when(F.col("event.event_id").isNull(), "no event_id")
              .when(F.col("event.sale_ts").isNull(), "no valid sale_ts")
              .when(F.col("event.store_id").isNull() | F.col("event.item_id").isNull(), "no store or item")
              .when(F.coalesce(F.col("event.quantity"), F.lit(0)) == 0, "no quantity")
              .when(F.col("event.net_amount").isNull(), "no valid net_amount"))
    return parsed.withColumn("reason", reason)


def store(batch: DataFrame, batch_id: int) -> None:
    """Writes one micro-batch. Running it again for the same batch changes nothing."""
    spark = batch.sparkSession
    batch.persist()
    try:
        good = (batch.where("reason IS NULL")
                .select("event.*", F.to_date("event.sale_ts").alias("sale_date"), "received_at")
                .dropDuplicates(["event_id"]))
        # Naming the days lets Iceberg skip every other partition when it looks for events it already has.
        days = [row.sale_date for row in good.select("sale_date").distinct().collect()]
        if days:
            good.createOrReplaceTempView("arrivals")
            listed = ", ".join(f"DATE '{day}'" for day in sorted(days))
            spark.sql(f"""
                MERGE INTO {RAW} AS t USING arrivals AS s
                ON t.event_id = s.event_id AND t.sale_date = s.sale_date AND t.sale_date IN ({listed})
                WHEN NOT MATCHED THEN INSERT (event_id, sale_ts, sale_date, store_id, item_id, channel, quantity,
                                              net_amount, loyalty_email, received_at)
                VALUES (s.event_id, s.sale_ts, s.sale_date, s.store_id, s.item_id, s.channel, s.quantity,
                        s.net_amount, s.loyalty_email, s.received_at)""")
        bad = batch.where("reason IS NOT NULL").select("topic_partition", "topic_offset", "payload", "reason", "received_at")
        if not bad.isEmpty():
            bad.createOrReplaceTempView("rejected")
            spark.sql(f"""
                MERGE INTO {QUARANTINE} AS t USING rejected AS s
                ON t.topic_partition = s.topic_partition AND t.topic_offset = s.topic_offset
                WHEN NOT MATCHED THEN INSERT *""")
    finally:
        batch.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default="pos-sales")
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--batch-size", type=int, default=100_000, help="most events per micro-batch")
    parser.add_argument("--interval", default="10 seconds")
    parser.add_argument("--until-caught-up", action="store_true", help="stop when everything in the topic is stored")
    args = parser.parse_args()

    spark = session("ingest-sales")
    create_tables(spark)
    messages = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
                .option("subscribe", args.topic)
                .option("startingOffsets", "earliest")
                .option("maxOffsetsPerTrigger", args.batch_size)
                .load())
    writer = parse(messages).writeStream.foreachBatch(store).option("checkpointLocation", args.checkpoint)
    writer = writer.trigger(availableNow=True) if args.until_caught_up else writer.trigger(processingTime=args.interval)
    writer.start().awaitTermination()


if __name__ == "__main__":
    main()
