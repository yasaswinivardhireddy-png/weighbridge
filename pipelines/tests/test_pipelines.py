import datetime as dt
import sys

import pytest

from conftest import event, messages
from weighbridge_pipelines import ingest_sales, migrate_hive, optimize_layout, publish_sales

DAY = dt.date(2026, 11, 27)


def ingest(spark, payloads, first_offset=0, batch_id=0):
    ingest_sales.store(ingest_sales.parse(messages(spark, payloads, first_offset)), batch_id)


class TestIngest:
    def test_replaying_a_batch_changes_nothing(self, lake):
        payloads = [event(i) for i in range(100)]
        ingest(lake, payloads)
        ingest(lake, payloads)  # Spark does this when it crashed before it saved its progress.

        assert lake.table(ingest_sales.RAW).count() == 100

    def test_drops_duplicates_within_and_across_batches(self, lake):
        ingest(lake, [event(1), event(1), event(2)])
        ingest(lake, [event(2), event(3)], first_offset=3, batch_id=1)

        ids = [row.event_id for row in lake.table(ingest_sales.RAW).orderBy("event_id").collect()]
        assert ids == ["e1", "e2", "e3"]

    def test_quarantines_bad_events_with_the_reason(self, lake):
        bad = ["not json", event(1, store_id=None), event(2, net_amount="a lot"), event(3, sale_ts="yesterday"),
               event(4, quantity=0)]
        ingest(lake, [event(0), *bad])
        ingest(lake, [event(0), *bad])

        assert lake.table(ingest_sales.RAW).count() == 1
        reasons = [row.reason for row in lake.table(ingest_sales.QUARANTINE).orderBy("topic_offset").collect()]
        assert reasons == ["no event_id", "no store or item", "no valid net_amount", "no valid sale_ts", "no quantity"]


class TestPublish:
    def test_publishes_a_day_once_and_again(self, lake):
        ingest(lake, [event(i) for i in range(50)] + [event(99, day=dt.date(2026, 11, 26))])

        assert publish_sales.publish(lake, DAY) == 50
        assert publish_sales.publish(lake, DAY) == 50
        assert lake.table(publish_sales.SALES).count() == 50

    def test_picks_up_late_events_on_a_rerun(self, lake):
        ingest(lake, [event(1)])
        publish_sales.publish(lake, DAY)
        ingest(lake, [event(2)], first_offset=1, batch_id=1)

        assert publish_sales.publish(lake, DAY) == 2

    def test_keeps_the_published_day_when_a_check_fails(self, lake):
        ingest(lake, [event(i) for i in range(10)])
        publish_sales.publish(lake, DAY)
        ingest(lake, [event(11, channel="fax")], first_offset=10, batch_id=1)

        with pytest.raises(publish_sales.ChecksFailed, match="channel: 1 lines"):
            publish_sales.publish(lake, DAY)
        assert lake.table(publish_sales.SALES).count() == 10

    def test_refuses_an_empty_day(self, lake):
        with pytest.raises(publish_sales.ChecksFailed, match="no sales at all"):
            publish_sales.publish(lake, DAY)


class TestLayout:
    @pytest.fixture
    def events(self, spark):
        spark.sql("DROP TABLE IF EXISTS lake.retail.events")
        spark.sql("CREATE TABLE lake.retail.events (day DATE, store_id BIGINT, amount DOUBLE) USING iceberg")
        spark.sql("""
            INSERT INTO lake.retail.events
            SELECT DATE_ADD(DATE '2026-11-01', CAST(id % 30 AS INT)), HASH(id) % 100, id / 7 FROM RANGE(30000)""")
        return spark

    def test_partitions_and_sorts_without_changing_the_data(self, events):
        before = events.sql("SELECT SUM(HASH(*)) AS h, COUNT(*) AS n FROM lake.retail.events").first()

        optimize_layout.apply_layout(events, "retail.events", "day", "DAY", ["store_id"])
        optimize_layout.apply_layout(events, "retail.events", "day", "DAY", ["store_id"])

        assert events.sql("SELECT SUM(HASH(*)) AS h, COUNT(*) AS n FROM lake.retail.events").first() == before
        assert optimize_layout.partition_fields(events, "retail.events") == ["day"]
        files = events.sql("SELECT partition.day AS day, COUNT(*) AS files FROM lake.retail.events.files GROUP BY 1").collect()
        assert len(files) == 30 and all(row.files == 1 for row in files)

    def test_replaces_the_previous_partitioning(self, events):
        optimize_layout.apply_layout(events, "retail.events", "day", "DAY", [])
        optimize_layout.apply_layout(events, "retail.events", "day", "MONTH", ["store_id"])

        assert optimize_layout.partition_fields(events, "retail.events") == ["months(day)"]


@pytest.mark.skipif(sys.platform == "win32", reason="Hive's metastore needs winutils on Windows")
class TestHiveMigration:
    @pytest.fixture
    def history(self, spark):
        spark.sql("DROP TABLE IF EXISTS lake.retail.sales_history")
        spark.sql("CREATE DATABASE IF NOT EXISTS spark_catalog.legacy")
        spark.sql("DROP TABLE IF EXISTS spark_catalog.legacy.sales_history")
        spark.sql("""
            CREATE TABLE spark_catalog.legacy.sales_history (sale_id BIGINT, store_id BIGINT, net_amount DECIMAL(18, 2))
            PARTITIONED BY (sale_date DATE) STORED AS PARQUET""")
        spark.sql("SET hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("""
            INSERT INTO spark_catalog.legacy.sales_history
            SELECT id, id % 9, id / 100, DATE_ADD(DATE '2024-01-01', CAST(id % 5 AS INT)) FROM RANGE(1000)""")
        return spark

    def test_adopts_the_files_of_a_hive_table(self, history):
        rows = migrate_hive.migrate(history, "legacy.sales_history", "retail.sales_history")

        assert rows == 1000
        paths = [row.file_path for row in history.sql("SELECT file_path FROM lake.retail.sales_history.files").collect()]
        assert paths and all("legacy.db/sales_history" in path for path in paths), "files were copied"

    def test_drops_the_new_table_when_the_data_differs(self, history, monkeypatch):
        prints = iter([{"2024-01-01": (200, 1)}, {"2024-01-01": (199, 2)}])
        monkeypatch.setattr(migrate_hive, "fingerprint", lambda *_: next(prints))

        with pytest.raises(migrate_hive.NotIdentical, match="1 partitions differ"):
            migrate_hive.migrate(history, "legacy.sales_history", "retail.sales_history")
        assert not history.catalog.tableExists("lake.retail.sales_history")
