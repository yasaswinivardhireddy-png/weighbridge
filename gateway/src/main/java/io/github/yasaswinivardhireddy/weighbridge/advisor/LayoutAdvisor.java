package io.github.yasaswinivardhireddy.weighbridge.advisor;

import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.ColumnPredicate;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.PredicateKind;
import io.github.yasaswinivardhireddy.weighbridge.catalog.Column;
import io.github.yasaswinivardhireddy.weighbridge.catalog.ColumnType;
import io.github.yasaswinivardhireddy.weighbridge.catalog.Granularity;
import io.github.yasaswinivardhireddy.weighbridge.catalog.TableInfo;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;

/**
 * Recommends how to partition and cluster a table, given the queries that ran against it.
 *
 * <p>It tries every partitioning column and granularity with every order of up to four clustering columns, and prices
 * the whole workload against each combination. Filters on clustering columns only help from left to right, so the
 * order matters as much as the choice.
 */
@Component
public class LayoutAdvisor {

    static final int MAX_PARTITIONS = 10_000;
    static final int MAX_CLUSTERING_COLUMNS = 4;
    private static final int CANDIDATE_COLUMNS = 6;
    /** Smaller partitions cost more in metadata than they save. */
    private static final long SMALLEST_PARTITION_BYTES = 256L * 1024 * 1024;
    /** Clustering skips whole storage blocks, never single rows. */
    private static final long BLOCK_BYTES = 128L * 1024 * 1024;
    private static final double WORTHWHILE_GAIN = 0.01;

    /** One past read of the table: the columns it used and the conditions it applied. */
    public record PastScan(List<String> columns, List<ColumnPredicate> predicates) {
    }

    /** {@code partitionBy} is null for a table without partitions. */
    public record Layout(String partitionBy, Granularity granularity, List<String> clusterBy) {
    }

    public record Advice(String table, int queries, Layout current, Layout advised, long bytesNow, long bytesAdvised,
                         String ddl) {
    }

    public Advice advise(TableInfo table, List<PastScan> workload) {
        Layout current = new Layout(table.partitioning() == null ? null : table.partitioning().column(),
                table.partitioning() == null ? null : table.partitioning().granularity(), table.clustering());
        double now = cost(table, current, workload);
        Layout best = current;
        double lowest = now;
        for (Layout candidate : candidates(table, workload)) {
            double cost = cost(table, candidate, workload);
            // A simpler layout wins unless the longer one clearly saves more.
            if (cost < lowest * (1 - WORTHWHILE_GAIN)) {
                best = candidate;
                lowest = cost;
            }
        }
        return new Advice(table.qualifiedName(), workload.size(), current, best, Math.round(now), Math.round(lowest),
                best.equals(current) ? null : ddl(table, best));
    }

    private static List<Layout> candidates(TableInfo table, List<PastScan> workload) {
        List<Layout> partitionings = new ArrayList<>();
        partitionings.add(new Layout(null, null, List.of()));
        for (Column column : table.columns()) {
            if (column.type().isTemporal() && column.firstDay() != null) {
                for (Granularity granularity : Granularity.values()) {
                    long partitions = partitions(granularity, column.firstDay(), column.lastDay());
                    if (partitions <= MAX_PARTITIONS
                            && table.rows() * table.bytesPerRow() / partitions >= SMALLEST_PARTITION_BYTES) {
                        partitionings.add(new Layout(column.name(), granularity, List.of()));
                    }
                }
            }
        }
        List<List<String>> orders = new ArrayList<>();
        List<String> partitionable = partitionings.stream().map(Layout::partitionBy).filter(Objects::nonNull).toList();
        extend(new ArrayList<>(), mostFiltered(table, workload, partitionable), orders);
        orders.sort(Comparator.comparingInt(List::size));
        return partitionings.stream()
                .flatMap(p -> orders.stream()
                        .map(order -> new Layout(p.partitionBy(), p.granularity(), order)))
                .toList();
    }

    /** Dates that can partition the table are left out: a partition filter saves the same, and its cost is known up front. */
    private static List<String> mostFiltered(TableInfo table, List<PastScan> workload, List<String> partitionable) {
        Map<String, Long> uses = workload.stream().flatMap(scan -> scan.predicates().stream())
                .map(ColumnPredicate::column)
                .filter(name -> table.column(name).type() != ColumnType.FLOAT64 && !partitionable.contains(name))
                .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
        return uses.entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue().reversed().thenComparing(Map.Entry.comparingByKey()))
                .limit(CANDIDATE_COLUMNS).map(Map.Entry::getKey).toList();
    }

    private static void extend(List<String> order, List<String> columns, List<List<String>> orders) {
        orders.add(List.copyOf(order));
        if (order.size() == MAX_CLUSTERING_COLUMNS) {
            return;
        }
        for (String column : columns) {
            if (!order.contains(column)) {
                order.add(column);
                extend(order, columns, orders);
                order.remove(order.size() - 1);
            }
        }
    }

    /** Bytes the workload would read with this layout. */
    static double cost(TableInfo table, Layout layout, List<PastScan> workload) {
        return workload.stream().mapToDouble(scan -> cost(table, layout, scan)).sum();
    }

    private static double cost(TableInfo table, Layout layout, PastScan scan) {
        double rows = table.rows();
        double partitionRows = rows;
        if (layout.partitionBy() != null) {
            Column column = table.column(layout.partitionBy());
            long all = partitions(layout.granularity(), column.firstDay(), column.lastDay());
            partitionRows = rows / all;
            ColumnPredicate predicate = scan.predicates().stream()
                    .filter(p -> p.column().equalsIgnoreCase(column.name()) && p.from() != null).findFirst().orElse(null);
            if (predicate != null) {
                rows = partitionRows * partitions(layout.granularity(), predicate.from(), predicate.to());
            }
        }
        double matching = 1;
        for (String name : layout.clusterBy()) {
            ColumnPredicate predicate = scan.predicates().stream()
                    .filter(p -> p.column().equalsIgnoreCase(name))
                    .min(Comparator.comparingDouble(ColumnPredicate::selectivity)).orElse(null);
            if (predicate == null) {
                break;
            }
            matching *= predicate.selectivity();
            if (predicate.kind() == PredicateKind.RANGE) {
                break;
            }
        }
        double smallest = Math.min(1, BLOCK_BYTES / table.bytesPerRow() / partitionRows);
        double bytesPerRow = scan.columns().stream().map(table::column).mapToDouble(Column::bytesPerValue).sum();
        return rows * Math.max(matching, smallest) * bytesPerRow;
    }

    private static long partitions(Granularity granularity, LocalDate from, LocalDate to) {
        long count = 0;
        for (LocalDate start = granularity.startOf(from); !start.isAfter(to); start = granularity.next(start)) {
            count++;
        }
        return count;
    }

    /** BigQuery cannot change the partitioning of a table in place, so the data moves to a new one. */
    static String ddl(TableInfo table, Layout layout) {
        StringBuilder sql = new StringBuilder("CREATE TABLE %s_v2".formatted(table.qualifiedName()));
        if (layout.partitionBy() != null) {
            ColumnType type = table.column(layout.partitionBy()).type();
            sql.append("\nPARTITION BY ").append(
                    type == ColumnType.DATE && layout.granularity() == Granularity.DAY ? layout.partitionBy()
                            : "%s_TRUNC(%s, %s)".formatted(type, layout.partitionBy(), layout.granularity()));
        }
        if (!layout.clusterBy().isEmpty()) {
            sql.append("\nCLUSTER BY ").append(String.join(", ", layout.clusterBy()));
        }
        if (layout.partitionBy() != null) {
            sql.append("\nOPTIONS (require_partition_filter = TRUE)");
        }
        return sql.append("\nAS SELECT * FROM ").append(table.qualifiedName()).toString();
    }
}
