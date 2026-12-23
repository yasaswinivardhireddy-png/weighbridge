package io.github.yasaswinivardhireddy.weighbridge.analysis;

import io.github.yasaswinivardhireddy.weighbridge.catalog.ColumnType;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.calcite.avatica.util.TimeUnitRange;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutable;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlUnresolvedFunction;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.SqlUserDefinedFunction;
import org.apache.calcite.util.ImmutableBitSet;

/**
 * Works out on which days of a temporal column a filter can be true. The conditions are compiled by Calcite and run
 * once per day, so every date function works without a special case for each.
 */
final class DayFilter {

    enum Conditions {
        /** Only the forms that BigQuery documents as able to skip partitions. */
        DOCUMENTED,
        /** Everything that depends on this column alone. */
        ALL
    }

    /** See "Isolate the partitioning column or use supported functions" in BigQuery's partition pruning guide. */
    private static final Set<String> DOCUMENTED_FUNCTIONS = Set.of("DATE", "DATE_ADD", "DATE_SUB", "DATE_TRUNC",
            "DATE_DIFF", "DATETIME_DIFF", "TIMESTAMP_ADD", "TIMESTAMP_SUB", "TIMESTAMP_TRUNC", "TIMESTAMP_DIFF",
            // How Calcite writes the functions above internally.
            "+", "-", "/INT", "REINTERPRET", "MINUS_DATE", "DATETIME_PLUS");
    private static final Set<TimeUnitRange> DOCUMENTED_PARTS = Set.of(TimeUnitRange.YEAR, TimeUnitRange.EPOCH);
    private static final Set<String> DOCUMENTED_FORMATS = Set.of("%F", "%Y-%m-%d", "%Y%m%d");
    private static final Set<TimeUnitRange> SAME_ALL_DAY = Set.of(TimeUnitRange.DAY, TimeUnitRange.DOW,
            TimeUnitRange.ISODOW, TimeUnitRange.DOY, TimeUnitRange.WEEK, TimeUnitRange.MONTH, TimeUnitRange.QUARTER,
            TimeUnitRange.YEAR, TimeUnitRange.ISOYEAR);
    private static final Pattern DATE_ONLY_FORMAT = Pattern.compile("(%[YymdFjUVWaAbBhGuwDeQ]|[^%])*");
    private static final Set<SqlKind> COMPARISONS = Set.of(SqlKind.EQUALS, SqlKind.NOT_EQUALS, SqlKind.LESS_THAN,
            SqlKind.LESS_THAN_OR_EQUAL, SqlKind.GREATER_THAN, SqlKind.GREATER_THAN_OR_EQUAL, SqlKind.IS_NULL,
            SqlKind.IS_NOT_NULL, SqlKind.IS_NOT_DISTINCT_FROM);
    private static final long LAST_MILLI_OF_DAY = 86_399_999L;

    /** AND, OR and leaf conditions; anything that cannot be used is replaced by "always true". */
    private sealed interface Condition {
        record All(List<Condition> parts) implements Condition { }

        record Any(List<Condition> parts) implements Condition { }

        record Leaf(int index) implements Condition { }

        record Always() implements Condition { }
    }

    private final RexBuilder rex;
    private final RelDataType rowType;
    private final EvaluationContext context;

    DayFilter(RexBuilder rex, RelDataType rowType, EvaluationContext context) {
        this.rex = rex;
        this.rowType = rowType;
        this.context = context;
    }

    /** The days between {@code first} and {@code last} on which the filter can hold. */
    DaySet matching(RexNode filter, int field, ColumnType type, LocalDate first, LocalDate last, Conditions which) {
        DaySet window = DaySet.all(first, last);
        if (filter == null) {
            return window;
        }
        List<RexNode> leaves = new ArrayList<>();
        Condition condition = build(RexUtil.expandSearch(rex, null, filter), field, type, which, leaves);
        if (leaves.isEmpty()) {
            return window;
        }
        String key = String.join("|", type.name(), first.toString(), last.toString(), condition.toString(), leaves.toString());
        return context.evaluated.computeIfAbsent(key, unknown -> evaluate(condition, leaves, field, type, window));
    }

    private DaySet evaluate(Condition condition, List<RexNode> leaves, int field, ColumnType type, DaySet window) {
        RexExecutable compiled = RexExecutorImpl.getExecutable(rex, leaves, rowType);
        compiled.setDataContext(context);
        BitSet days = new BitSet(window.length());
        try {
            for (int i = 0; i < window.length(); i++) {
                long day = window.first().toEpochDay() + i;
                Object[] atStart = run(compiled, field, type == ColumnType.DATE ? (Object) (int) day : day * 86_400_000L);
                Object[] atEnd = type == ColumnType.DATE ? atStart
                        : run(compiled, field, day * 86_400_000L + LAST_MILLI_OF_DAY);
                days.set(i, holds(condition, atStart, atEnd));
            }
            Object[] withoutDate = run(compiled, field, null);
            return new DaySet(window.first(), window.length(), days, holds(condition, withoutDate, withoutDate));
        } catch (RuntimeException e) {
            return window; // A condition that cannot be evaluated here limits nothing.
        }
    }

    /** Whether any part of the filter mentions the column. */
    static boolean mentions(RexNode filter, int field) {
        return filter != null && RelOptUtil.InputFinder.bits(filter).get(field);
    }

    private Object[] run(RexExecutable compiled, int field, Object value) {
        Object[] row = new Object[rowType.getFieldCount()];
        row[field] = value;
        context.row(row);
        return compiled.execute();
    }

    private static boolean holds(Condition condition, Object[] atStart, Object[] atEnd) {
        return switch (condition) {
            case Condition.All all -> all.parts().stream().allMatch(part -> holds(part, atStart, atEnd));
            case Condition.Any any -> any.parts().stream().anyMatch(part -> holds(part, atStart, atEnd));
            case Condition.Leaf leaf -> Boolean.TRUE.equals(atStart[leaf.index()])
                    || Boolean.TRUE.equals(atEnd[leaf.index()]);
            case Condition.Always always -> true;
        };
    }

    private Condition build(RexNode node, int field, ColumnType type, Conditions which, List<RexNode> leaves) {
        if (node.getKind() == SqlKind.AND || node.getKind() == SqlKind.OR) {
            List<Condition> parts = ((RexCall) node).getOperands().stream()
                    .map(part -> build(part, field, type, which, leaves)).toList();
            return node.getKind() == SqlKind.AND ? new Condition.All(parts) : new Condition.Any(parts);
        }
        ImmutableBitSet used = RelOptUtil.InputFinder.bits(node);
        if (!used.equals(ImmutableBitSet.of(field)) || !canEvaluate(node)
                || which == Conditions.DOCUMENTED && !isDocumented(node, field)) {
            return new Condition.Always();
        }
        if (type == ColumnType.DATE) {
            return leaf(node, leaves);
        }
        // Within a day a timestamp moves from start to end, so only conditions that cannot flip in between are usable.
        if (!isDocumented(node, field) && !isSameAllDay(node, field)
                || node.getKind() == SqlKind.NOT_EQUALS || node.getKind() == SqlKind.NOT) {
            return new Condition.Always();
        }
        if (node.getKind() == SqlKind.EQUALS) {
            List<RexNode> sides = ((RexCall) node).getOperands();
            return new Condition.All(List.of(
                    leaf(rex.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, sides), leaves),
                    leaf(rex.makeCall(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, sides), leaves)));
        }
        return leaf(node, leaves);
    }

    private static Condition leaf(RexNode node, List<RexNode> leaves) {
        leaves.add(node);
        return new Condition.Leaf(leaves.size() - 1);
    }

    private static boolean canEvaluate(RexNode node) {
        return RexUtil.isDeterministic(node) && !RexUtil.containsCorrelation(node) && !callsUnknownFunction(node);
    }

    private static boolean callsUnknownFunction(RexNode node) {
        return node instanceof RexCall call && (call.getOperator() instanceof SqlUnresolvedFunction
                || call.getOperator() instanceof SqlUserDefinedFunction
                || call.getOperands().stream().anyMatch(DayFilter::callsUnknownFunction));
    }

    private static boolean isDocumented(RexNode condition, int field) {
        List<RexCall> wrappers = wrappers(condition, field);
        return wrappers != null && wrappers.stream().allMatch(DayFilter::isDocumentedFunction);
    }

    private static boolean isDocumentedFunction(RexCall call) {
        String name = call.getOperator().getName().toUpperCase(Locale.ROOT);
        return switch (name) {
            case "EXTRACT" -> DOCUMENTED_PARTS.contains(literal(call, 0, TimeUnitRange.class));
            case "FORMAT_TIMESTAMP" -> DOCUMENTED_FORMATS.contains(literal(call, 0, String.class));
            case "CAST" -> !SqlTypeUtil.inCharFamily(call.getType());
            default -> DOCUMENTED_FUNCTIONS.contains(name);
        };
    }

    /** Whether the function closest to the column already drops the time of day. */
    private static boolean isSameAllDay(RexNode condition, int field) {
        List<RexCall> wrappers = wrappers(condition, field);
        if (wrappers == null || wrappers.isEmpty()) {
            return false;
        }
        RexCall innermost = wrappers.get(wrappers.size() - 1);
        return innermost.getType().getSqlTypeName() == SqlTypeName.DATE
                || innermost.getOperator().getName().equals("EXTRACT")
                        && SAME_ALL_DAY.contains(literal(innermost, 0, TimeUnitRange.class))
                || innermost.getOperator().getName().startsWith("FORMAT_")
                        && literal(innermost, 0, String.class) instanceof String format
                        && DATE_ONLY_FORMAT.matcher(format).matches();
    }

    /**
     * The functions between a comparison and the column, outermost first, when the column appears once and is compared
     * with a constant. Otherwise null.
     */
    private static List<RexCall> wrappers(RexNode condition, int field) {
        if (!COMPARISONS.contains(condition.getKind())) {
            return null;
        }
        List<RexCall> path = new ArrayList<>();
        RexNode node = condition;
        while (node instanceof RexCall call) {
            List<RexNode> users = call.getOperands().stream().filter(operand -> mentions(operand, field)).toList();
            if (users.size() != 1) {
                return null;
            }
            if (call != condition) {
                path.add(call);
            }
            node = users.get(0);
        }
        return node instanceof RexInputRef ? path : null;
    }

    private static <T> T literal(RexCall call, int operand, Class<T> type) {
        return call.getOperands().get(operand) instanceof RexLiteral literal ? literal.getValueAs(type) : null;
    }
}
