package io.github.yasaswinivardhireddy.weighbridge.catalog;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.StandardSQLTypeName;
import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.Test;

class BigQueryCatalogLoaderTest {

    @Test
    void readsPartitionIdsOfEveryGranularity() {
        assertThat(BigQueryCatalogLoader.partitionStart("20261127")).isEqualTo(LocalDate.of(2026, 11, 27));
        assertThat(BigQueryCatalogLoader.partitionStart("202611")).isEqualTo(LocalDate.of(2026, 11, 1));
        assertThat(BigQueryCatalogLoader.partitionStart("2026")).isEqualTo(LocalDate.of(2026, 1, 1));
        assertThat(BigQueryCatalogLoader.partitionStart("__NULL__")).isNull();
        assertThat(BigQueryCatalogLoader.partitionStart("__UNPARTITIONED__")).isNull();
    }

    @Test
    void samplesBigTablesAndFiltersOnThePartitioningColumn() {
        List<Field> fields = List.of(
                Field.of("day", StandardSQLTypeName.DATE),
                Field.of("name", StandardSQLTypeName.STRING),
                Field.newBuilder("tags", StandardSQLTypeName.STRING).setMode(Field.Mode.REPEATED).build());

        assertThat(BigQueryCatalogLoader.statisticsQuery("retail.events", fields,
                new Partitioning("day", Granularity.DAY, true), true)).isEqualTo("SELECT COUNT(*) AS total, "
                        + "APPROX_COUNT_DISTINCT(`day`) AS distinct_0, MIN(`day`) AS first_0, MAX(`day`) AS last_0, "
                        + "APPROX_COUNT_DISTINCT(`name`) AS distinct_1, AVG(BYTE_LENGTH(`name`)) AS length_1, "
                        + "APPROX_COUNT_DISTINCT(TO_JSON_STRING(`tags`)) AS distinct_2, "
                        + "AVG(BYTE_LENGTH(TO_JSON_STRING(`tags`))) AS length_2 "
                        + "FROM `retail.events` TABLESAMPLE SYSTEM (1 PERCENT) WHERE `day` IS NOT NULL");
    }
}
