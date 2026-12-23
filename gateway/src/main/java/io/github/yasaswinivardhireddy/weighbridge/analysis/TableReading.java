package io.github.yasaswinivardhireddy.weighbridge.analysis;

import io.github.yasaswinivardhireddy.weighbridge.analysis.DayFilter.Conditions;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.ColumnPredicate;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.Finding;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.PredicateKind;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.RestrictedColumn;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.Rule;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.Scan;
import io.github.yasaswinivardhireddy.weighbridge.analysis.SqlAnalyzer.PlannedScan;
import io.github.yasaswinivardhireddy.weighbridge.catalog.Column;
import io.github.yasaswinivardhireddy.weighbridge.catalog.ColumnType;
import io.github.yasaswinivardhireddy.weighbridge.catalog.Partitioning;
import io.github.yasaswinivardhireddy.weighbridge.catalog.TableInfo;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.util.ImmutableBitSet;

/** Works out how much of one table a query reads, how much it needs, and the filter that closes the gap. */
final class TableReading {

    static final long MINIMUM_BYTES = 10L * 1024 * 1024;
    private static final int LONGEST_DATE_LIST = 100;
    private static final double UNKNOWN_EQUALITY = 0.1;
    private static final double UNKNOWN_RANGE = 1.0 / 3;

    private final int id;
    private final TableInfo table;
    private final List<PlannedScan> planned;
    private final ImmutableBitSet mentioned;
    private final JoinedDates joins;
    private final RexBuilder rex;
    private final EvaluationContext context;
    private final double bytesPerRow;
    private final Scan scan;
    private Finding finding;
    private String filter;

    TableReading(int id, List<PlannedScan> planned, ImmutableBitSet read, ImmutableBitSet mentioned, JoinedDates joins,
                 RexBuilder rex, EvaluationContext context) {
        this.id = id;
        this.table = JoinedDates.table(planned.get(0).scan());
        this.planned = planned;
        this.mentioned = mentioned;
        this.joins = joins;
        this.rex = rex;
        this.context = context;
        List<Column> columns = columns(read);
        this.bytesPerRow = columns.stream().mapToDouble(Column::bytesPerValue).sum();
        List<String> names = columns.stream().map(Column::name).toList();
        List<RestrictedColumn> restricted = columns(mentioned).stream()
                .filter(column -> column.policyTag() != null)
                .map(column -> new RestrictedColumn(table.qualifiedName() + "." + column.name(), column.policyTag()))
                .toList();

        if (table.partitioning() == null || table.partitions().isEmpty()) {
            long bytes = bytes(table.rows());
            this.scan = new Scan(table.qualifiedName(), names, restricted, 0, 0, 0, bytes, bytes, predicates());
            return;
        }
        int column = table.indexOf(table.partitioning().column());
        LocalDate first = table.partitions().firstKey();
        LocalDate last = table.partitioning().granularity().next(table.partitions().lastKey()).minusDays(1);
        DaySet asWritten = days(column, first, last, Conditions.DOCUMENTED);
        DaySet useful = limitByJoin(column, days(column, first, last, Conditions.ALL));
        DaySet filtered = asWritten;
        if (!useful.includesNull() && partitionsIn(useful) < partitionsIn(asWritten)) {
            filtered = chooseFilter(asWritten, useful);
        }
        this.finding = explain(column, partitionsIn(asWritten), partitionsIn(filtered));
        this.scan = new Scan(table.qualifiedName(), names, restricted, table.partitions().size(),
                partitionsIn(asWritten), partitionsIn(filtered), bytes(rowsIn(asWritten)), bytes(rowsIn(filtered)),
                predicates());
    }

    Scan scan() {
        return scan;
    }

    /** What is wrong with the way the query filters this table, or null. */
    Finding finding() {
        return finding;
    }

    /** The partition filter to add, or null when the query already reads as little as it can. */
    String filter() {
        return filter;
    }

    /** The table as a subquery with only the columns the query mentions and the partitions it needs. */
    String filteredTable(String reference, String impliedAlias) {
        String columns = String.join(", ", columns(mentioned.set(table.indexOf(table.partitioning().column()))).stream()
                .map(column -> quote(column.name())).toList());
        return "(SELECT " + columns + " FROM " + reference + " WHERE " + filter + ")"
                + (impliedAlias == null ? "" : " AS " + quote(impliedAlias));
    }

    private List<Column> columns(ImmutableBitSet indexes) {
        return indexes.toList().stream().map(table.columns()::get).toList();
    }

    private long bytes(long rows) {
        return rows == 0 ? 0 : Math.max(MINIMUM_BYTES, Math.round(rows * bytesPerRow));
    }

    /** Days that any scan of this reference can use. */
    private DaySet days(int column, LocalDate first, LocalDate last, Conditions which) {
        ColumnType type = table.columns().get(column).type();
        return planned.stream()
                .map(scan -> new DayFilter(rex, scan.scan().getRowType(), context)
                        .matching(scan.filter(), column, type, first, last, which))
                .reduce(DaySet.none(first, last), DaySet::union);
    }

    private DaySet limitByJoin(int column, DaySet days) {
        Set<LocalDate> joined = planned.size() == 1 ? joins.of(id, column) : null;
        return joined == null ? days : days.retain(joined);
    }

    /** Filters on a range when the days are close together, otherwise on a list, such as the holidays of a year. */
    private DaySet chooseFilter(DaySet asWritten, DaySet useful) {
        String column = quote(table.partitioning().column());
        ColumnType type = table.column(table.partitioning().column()).type();
        if (useful.isEmpty()) {
            filter = "FALSE";
            return useful;
        }
        DaySet range = asWritten.between(useful.firstDay(), useful.lastDay());
        if (type == ColumnType.DATE && useful.count() <= LONGEST_DATE_LIST && useful.count() * 2 <= range.count()) {
            List<String> days = useful.days().stream()
                    .mapToObj(day -> "DATE '" + useful.first().plusDays(day) + "'").toList();
            filter = column + " IN (" + String.join(", ", days) + ")";
            return useful;
        }
        filter = switch (type) {
            case DATE -> "%s BETWEEN DATE '%s' AND DATE '%s'".formatted(column, useful.firstDay(), useful.lastDay());
            case TIMESTAMP -> "%1$s >= TIMESTAMP '%2$s 00:00:00+00' AND %1$s < TIMESTAMP '%3$s 00:00:00+00'"
                    .formatted(column, useful.firstDay(), useful.lastDay().plusDays(1));
            default -> "%1$s >= DATETIME '%2$s 00:00:00' AND %1$s < DATETIME '%3$s 00:00:00'"
                    .formatted(column, useful.firstDay(), useful.lastDay().plusDays(1));
        };
        return range;
    }

    private Finding explain(int column, int reads, int needs) {
        Partitioning partitioning = table.partitioning();
        int all = table.partitions().size();
        if (needs < reads) {
            boolean fromJoin = joins.of(id, column) != null;
            String cause = fromJoin
                    ? "The dates come from a joined table, which BigQuery only reads while the query runs"
                    : "The filter on " + partitioning.column() + " uses a function BigQuery cannot match to partitions";
            return new Finding(fromJoin ? Rule.PARTITION_FILTER_IN_JOIN : Rule.PARTITION_FILTER_IGNORED,
                    table.qualifiedName(), "%s, so it reads %d of %d partitions when %d %s enough. Filter directly: %s"
                            .formatted(cause, reads, all, needs, needs == 1 ? "is" : "are", filter));
        }
        boolean mentionsColumn = planned.stream().anyMatch(scan -> DayFilter.mentions(scan.filter(), column));
        return reads == all && all > 1 && !mentionsColumn
                ? new Finding(Rule.PARTITION_FILTER_MISSING, table.qualifiedName(),
                        "No filter on %s, so all %d partitions are read.".formatted(partitioning.column(), all))
                : null;
    }

    private int partitionsIn(DaySet days) {
        return (int) table.partitions().keySet().stream().filter(start -> isRead(start, days)).count();
    }

    private long rowsIn(DaySet days) {
        return table.partitions().entrySet().stream().filter(partition -> isRead(partition.getKey(), days))
                .mapToLong(Map.Entry::getValue).sum();
    }

    private boolean isRead(LocalDate start, DaySet days) {
        return days.anyBetween(start, table.partitioning().granularity().next(start));
    }

    /** The conditions on each column, for the layout advisor. */
    private List<ColumnPredicate> predicates() {
        List<ColumnPredicate> predicates = new ArrayList<>();
        for (int i = 0; i < table.columns().size(); i++) {
            Column column = table.columns().get(i);
            if (column.type().isTemporal() && column.firstDay() != null) {
                DaySet days = limitByJoin(i, days(i, column.firstDay(), column.lastDay(), Conditions.ALL));
                if (!days.isEverything() && !days.isEmpty()) {
                    predicates.add(new ColumnPredicate(column.name(),
                            days.count() == 1 ? PredicateKind.EQUALITY : PredicateKind.RANGE,
                            (double) days.count() / days.length(), days.firstDay(), days.lastDay()));
                }
            }
        }
        if (planned.size() == 1 && planned.get(0).filter() != null) {
            RexNode expanded = RexUtil.expandSearch(rex, null, planned.get(0).filter());
            for (RexNode condition : RelOptUtil.conjunctions(expanded)) {
                ImmutableBitSet used = RelOptUtil.InputFinder.bits(condition);
                if (used.cardinality() == 1 && !table.columns().get(used.nth(0)).type().isTemporal()) {
                    predicates.add(predicate(table.columns().get(used.nth(0)), condition));
                }
            }
        }
        return predicates;
    }

    private static ColumnPredicate predicate(Column column, RexNode condition) {
        int values = constantsComparedWith(condition);
        if (values == 0) {
            return new ColumnPredicate(column.name(), PredicateKind.RANGE, UNKNOWN_RANGE, null, null);
        }
        double selectivity = column.distinct() == 0 ? UNKNOWN_EQUALITY : Math.min(1, (double) values / column.distinct());
        return new ColumnPredicate(column.name(), PredicateKind.EQUALITY, selectivity, null, null);
    }

    /** The number of constants in {@code column = a OR column = b}, or 0 when the condition has another form. */
    private static int constantsComparedWith(RexNode condition) {
        if (condition.getKind() == SqlKind.OR) {
            List<Integer> counts = ((RexCall) condition).getOperands().stream()
                    .map(TableReading::constantsComparedWith).toList();
            return counts.contains(0) ? 0 : counts.stream().mapToInt(Integer::intValue).sum();
        }
        if (condition.getKind() != SqlKind.EQUALS) {
            return 0;
        }
        List<RexNode> sides = ((RexCall) condition).getOperands();
        return sides.get(0) instanceof RexInputRef && RexUtil.isConstant(sides.get(1))
                || sides.get(1) instanceof RexInputRef && RexUtil.isConstant(sides.get(0)) ? 1 : 0;
    }

    private static String quote(String name) {
        return name.matches("[A-Za-z_][A-Za-z0-9_]*") && !name.equalsIgnoreCase("date") ? name : "`" + name + "`";
    }
}
