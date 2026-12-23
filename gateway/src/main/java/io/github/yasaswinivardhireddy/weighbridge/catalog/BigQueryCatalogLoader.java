package io.github.yasaswinivardhireddy.weighbridge.catalog;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableResult;
import com.google.cloud.bigquery.TimePartitioning;
import io.github.yasaswinivardhireddy.weighbridge.common.WeighbridgeProperties;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Reads schemas, layouts and statistics from BigQuery. New tables show up without any configuration. */
@Component
class BigQueryCatalogLoader {

    private static final Logger log = LoggerFactory.getLogger(BigQueryCatalogLoader.class);
    private static final long SAMPLE_ABOVE_BYTES = 1L << 30;

    private final BigQuery client;
    private final WeighbridgeProperties properties;

    BigQueryCatalogLoader(BigQuery client, WeighbridgeProperties properties) {
        this.client = client;
        this.properties = properties;
    }

    Catalog load() {
        List<TableInfo> tables = new ArrayList<>();
        for (String dataset : properties.datasets()) {
            for (Table listed : client.listTables(dataset).iterateAll()) {
                Table table = client.getTable(listed.getTableId());
                if (table != null && table.getDefinition() instanceof StandardTableDefinition definition) {
                    tables.add(describe(table, definition));
                }
            }
        }
        return new Catalog(properties.project(), tables);
    }

    private TableInfo describe(Table table, StandardTableDefinition definition) {
        String dataset = table.getTableId().getDataset();
        String name = table.getTableId().getTable();
        List<Field> fields = definition.getSchema().getFields();
        Partitioning partitioning = partitioning(definition.getTimePartitioning(), fields);
        NavigableMap<LocalDate, Long> partitions =
                partitioning == null ? new TreeMap<>() : partitionRows(dataset, name, partitioning);

        FieldValueList statistics = first(statisticsQuery(dataset + "." + name, fields, partitioning,
                table.getNumBytes() != null && table.getNumBytes() > SAMPLE_ABOVE_BYTES));
        List<Column> columns = new ArrayList<>();
        for (int i = 0; i < fields.size(); i++) {
            columns.add(column(dataset + "." + name, fields.get(i), i, statistics));
        }
        long rows = partitions.isEmpty()
                ? table.getNumRows() == null || table.getNumRows().signum() == 0
                        ? statistics.get("total").getLongValue() : table.getNumRows().longValue()
                : partitions.values().stream().mapToLong(Long::longValue).sum();
        List<String> clustering =
                definition.getClustering() == null ? List.of() : definition.getClustering().getFields();
        boolean dimension = partitioning == null && rows <= properties.dimensionRows()
                && columns.stream().anyMatch(column -> column.type() == ColumnType.DATE);
        return new TableInfo(dataset, name, columns, rows, partitioning, clustering, partitions,
                dimension ? values(dataset + "." + name, columns) : null);
    }

    private static Partitioning partitioning(TimePartitioning time, List<Field> fields) {
        if (time == null || time.getField() == null || time.getType() == TimePartitioning.Type.HOUR) {
            return null;
        }
        boolean known = fields.stream().anyMatch(field -> field.getName().equalsIgnoreCase(time.getField()));
        return known ? new Partitioning(time.getField(), Granularity.valueOf(time.getType().name()),
                Boolean.TRUE.equals(time.getRequirePartitionFilter())) : null;
    }

    private Column column(String table, Field field, int index, FieldValueList statistics) {
        ColumnType type = type(field);
        String configured = properties.restrictedColumns().get(table + "." + field.getName());
        String tag = field.getPolicyTags() == null || field.getPolicyTags().getNames().isEmpty()
                ? configured : field.getPolicyTags().getNames().get(0);
        FieldValue length = type.hasVariableLength() ? statistics.get("length_" + index) : null;
        LocalDate firstDay = null;
        LocalDate lastDay = null;
        if (type.isTemporal() && !statistics.get("first_" + index).isNull()) {
            firstDay = LocalDate.parse(statistics.get("first_" + index).getStringValue());
            lastDay = LocalDate.parse(statistics.get("last_" + index).getStringValue());
        }
        return new Column(field.getName(), type, length == null || length.isNull() ? 0 : length.getDoubleValue(), tag,
                statistics.get("distinct_" + index).getLongValue(), firstDay, lastDay);
    }

    /** Arrays, structs and other rich types are measured as text. */
    private static ColumnType type(Field field) {
        String name = field.getType().getStandardType().name();
        boolean simple = field.getMode() != Field.Mode.REPEATED
                && Arrays.stream(ColumnType.values()).anyMatch(type -> type.name().equals(name));
        return simple ? ColumnType.valueOf(name) : ColumnType.STRING;
    }

    /** One query for all columns. Big tables are sampled, because reading them in full would cost more than it saves. */
    static String statisticsQuery(String table, List<Field> fields, Partitioning partitioning, boolean sample) {
        List<String> expressions = new ArrayList<>(List.of("COUNT(*) AS total"));
        for (int i = 0; i < fields.size(); i++) {
            Field field = fields.get(i);
            ColumnType type = type(field);
            String column = "`" + field.getName() + "`";
            boolean plain = type.name().equals(field.getType().getStandardType().name())
                    && field.getMode() != Field.Mode.REPEATED;
            String value = plain ? column : "TO_JSON_STRING(" + column + ")";
            expressions.add("APPROX_COUNT_DISTINCT(%s) AS distinct_%d".formatted(value, i));
            if (type.hasVariableLength()) {
                expressions.add("AVG(BYTE_LENGTH(%s)) AS length_%d".formatted(value, i));
            }
            if (type.isTemporal()) {
                String day = type == ColumnType.DATE ? column : "DATE(" + column + ")";
                expressions.add("MIN(%1$s) AS first_%2$d, MAX(%1$s) AS last_%2$d".formatted(day, i));
            }
        }
        return "SELECT " + String.join(", ", expressions) + " FROM `" + table + "`"
                + (sample ? " TABLESAMPLE SYSTEM (1 PERCENT)" : "")
                + (partitioning == null ? "" : " WHERE `" + partitioning.column() + "` IS NOT NULL");
    }

    /** Uses BigQuery's metadata, and counts when that is not available, which only reads the partitioning column. */
    private NavigableMap<LocalDate, Long> partitionRows(String dataset, String table, Partitioning partitioning) {
        NavigableMap<LocalDate, Long> rows = new TreeMap<>();
        try {
            for (FieldValueList row : query("""
                    SELECT partition_id, SUM(total_rows) AS total_rows FROM `%s`.INFORMATION_SCHEMA.PARTITIONS
                    WHERE table_name = '%s' GROUP BY partition_id""".formatted(dataset, table)).iterateAll()) {
                LocalDate start = partitionStart(row.get("partition_id").getStringValue());
                if (start != null) {
                    rows.put(start, row.get("total_rows").getLongValue());
                }
            }
        } catch (BigQueryException e) {
            log.debug("No partition metadata for {}.{}, counting instead: {}", dataset, table, e.getMessage());
        }
        if (rows.isEmpty()) {
            String day = "DATE_TRUNC(DATE(`%s`), %s)".formatted(partitioning.column(), partitioning.granularity());
            for (FieldValueList row : query("SELECT %s AS start, COUNT(*) AS total_rows FROM `%s.%s` WHERE `%s` IS NOT NULL "
                    .formatted(day, dataset, table, partitioning.column()) + "GROUP BY start").iterateAll()) {
                rows.put(LocalDate.parse(row.get("start").getStringValue()), row.get("total_rows").getLongValue());
            }
        }
        return rows;
    }

    /** Partition ids look like 2026, 202611 or 20261127. Rows without a date are in __NULL__ or __UNPARTITIONED__. */
    static LocalDate partitionStart(String id) {
        return id.matches("\\d{4}(\\d{2}){0,2}")
                ? LocalDate.parse((id + "0101").substring(0, 8), DateTimeFormatter.BASIC_ISO_DATE) : null;
    }

    private List<Object[]> values(String table, List<Column> columns) {
        List<Object[]> rows = new ArrayList<>();
        for (FieldValueList row : query("SELECT * FROM `" + table + "`").iterateAll()) {
            Object[] values = new Object[columns.size()];
            for (int i = 0; i < values.length; i++) {
                values[i] = row.get(i).isNull() ? null : value(columns.get(i).type(), row.get(i));
            }
            rows.add(values);
        }
        return rows;
    }

    private static Object value(ColumnType type, FieldValue value) {
        return switch (type) {
            case BOOL -> value.getBooleanValue();
            case INT64 -> value.getLongValue();
            case FLOAT64 -> value.getDoubleValue();
            case NUMERIC, BIGNUMERIC -> new BigDecimal(value.getStringValue());
            case DATE -> LocalDate.parse(value.getStringValue());
            case STRING -> value.getStringValue();
            default -> null;
        };
    }

    private FieldValueList first(String sql) {
        return query(sql).iterateAll().iterator().next();
    }

    private TableResult query(String sql) {
        try {
            return client.query(QueryJobConfiguration.of(sql));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while reading the catalog", e);
        }
    }
}
