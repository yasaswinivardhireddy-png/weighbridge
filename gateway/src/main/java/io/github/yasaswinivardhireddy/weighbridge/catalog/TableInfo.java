package io.github.yasaswinivardhireddy.weighbridge.catalog;

import java.time.LocalDate;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;

/**
 * A table's schema, layout and size.
 *
 * @param partitioning null when the table is not partitioned
 * @param partitions   rows per partition, keyed by the partition's first day
 * @param values       every row of a small dimension table, or null; dates are {@link LocalDate}
 */
public record TableInfo(String dataset, String name, List<Column> columns, long rows, Partitioning partitioning,
                        List<String> clustering, NavigableMap<LocalDate, Long> partitions, List<Object[]> values) {

    public TableInfo {
        columns = List.copyOf(columns);
        clustering = List.copyOf(clustering);
        partitions = new TreeMap<>(partitions);
    }

    public String qualifiedName() {
        return dataset + "." + name;
    }

    public Column column(String columnName) {
        for (Column column : columns) {
            if (column.name().equalsIgnoreCase(columnName)) {
                return column;
            }
        }
        throw new IllegalArgumentException(qualifiedName() + " has no column " + columnName);
    }

    public int indexOf(String columnName) {
        return columns.indexOf(column(columnName));
    }

    public double bytesPerRow() {
        return columns.stream().mapToDouble(Column::bytesPerValue).sum();
    }
}
