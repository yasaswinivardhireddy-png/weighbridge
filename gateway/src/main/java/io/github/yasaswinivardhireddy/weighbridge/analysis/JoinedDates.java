package io.github.yasaswinivardhireddy.weighbridge.analysis;

import io.github.yasaswinivardhireddy.weighbridge.catalog.TableInfo;
import java.time.LocalDate;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.calcite.interpreter.Interpreter;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelVisitor;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.mapping.IntPair;

/**
 * Finds the dates that a join allows. Retail queries often pick a fiscal week from a calendar table and join it to
 * sales; BigQuery only learns the dates while the query runs, which is too late to skip partitions. The calendar is
 * small and its rows are in the catalog, so that side of the join can be evaluated up front.
 */
final class JoinedDates extends RelVisitor {

    private record ScannedColumn(int reference, int column) {
    }

    private final EvaluationContext context;
    private final Map<ScannedColumn, Set<LocalDate>> dates = new HashMap<>();

    private JoinedDates(EvaluationContext context) {
        this.context = context;
    }

    static JoinedDates in(RelNode plan, EvaluationContext context) {
        JoinedDates visitor = new JoinedDates(context);
        visitor.go(plan);
        return visitor;
    }

    /** The only dates of a column that can survive the joins, or null when no join limits it. */
    Set<LocalDate> of(int reference, int column) {
        return dates.get(new ScannedColumn(reference, column));
    }

    @Override
    public void visit(RelNode node, int ordinal, RelNode parent) {
        if (node instanceof Join join
                && (join.getJoinType() == JoinRelType.INNER || join.getJoinType() == JoinRelType.SEMI)) {
            for (IntPair keys : join.analyzeCondition().pairs()) {
                infer(join.getLeft(), keys.source, join.getRight(), keys.target);
                infer(join.getRight(), keys.target, join.getLeft(), keys.source);
            }
        }
        super.visit(node, ordinal, parent);
    }

    private void infer(RelNode large, int largeKey, RelNode small, int smallKey) {
        ScannedColumn column = trace(large, largeKey);
        if (column == null || !isDate(large, largeKey) || !isDate(small, smallKey) || !canEvaluate(small)) {
            return;
        }
        evaluate(small, smallKey).ifPresent(found -> dates.merge(column, found, (existing, added) -> {
            Set<LocalDate> both = new HashSet<>(existing);
            both.retainAll(added);
            return both;
        }));
    }

    /** The dates one output column takes, or empty when they cannot be worked out up front. */
    private Optional<Set<LocalDate>> evaluate(RelNode plan, int key) {
        if (plan instanceof Project project && project.getProjects().get(key) instanceof RexInputRef input) {
            return evaluate(project.getInput(), input.getIndex());
        }
        if (plan instanceof Aggregate aggregate) {
            if (key < aggregate.getGroupCount()) {
                return evaluate(aggregate.getInput(), aggregate.getGroupSet().nth(key));
            }
            AggregateCall call = aggregate.getAggCallList().get(key - aggregate.getGroupCount());
            if (aggregate.getGroupCount() > 0 || call.hasFilter()) {
                return Optional.empty();
            }
            return switch (call.getAggregation().getKind()) {
                case MAX -> evaluate(aggregate.getInput(), call.getArgList().get(0)).map(JoinedDates::latest);
                case MIN -> evaluate(aggregate.getInput(), call.getArgList().get(0)).map(JoinedDates::earliest);
                case SINGLE_VALUE -> evaluate(aggregate.getInput(), call.getArgList().get(0));
                default -> Optional.empty();
            };
        }
        Set<LocalDate> found = new HashSet<>();
        try (Interpreter interpreter = new Interpreter(context, plan);
                Enumerator<Object[]> rows = interpreter.enumerator()) {
            while (rows.moveNext()) {
                if (rows.current()[key] instanceof Number day) {
                    found.add(LocalDate.ofEpochDay(day.longValue()));
                }
            }
            return Optional.of(found);
        } catch (RuntimeException e) {
            return Optional.empty(); // Something the interpreter cannot run: assume the join allows every date.
        }
    }

    private static Set<LocalDate> latest(Set<LocalDate> dates) {
        return dates.isEmpty() ? dates : Set.of(Collections.max(dates));
    }

    private static Set<LocalDate> earliest(Set<LocalDate> dates) {
        return dates.isEmpty() ? dates : Set.of(Collections.min(dates));
    }

    private static boolean isDate(RelNode node, int field) {
        RelDataType type = node.getRowType().getFieldList().get(field).getType();
        return type.getSqlTypeName() == SqlTypeName.DATE;
    }

    /** True when every table under the node is a small one whose rows are in the catalog. */
    private static boolean canEvaluate(RelNode node) {
        if (node instanceof TableScan scan) {
            CatalogSchema.CatalogTable table = scan.getTable().unwrap(CatalogSchema.CatalogTable.class);
            return table != null && table.info.values() != null;
        }
        return !node.getInputs().isEmpty() && node.getInputs().stream().allMatch(JoinedDates::canEvaluate);
    }

    /**
     * Follows an output column down to the table it comes from. Stops at anything where dropping rows early could
     * change the result, such as LIMIT or a window function.
     */
    private static ScannedColumn trace(RelNode node, int field) {
        return switch (node) {
            case TableScan scan -> scan.getTable().unwrap(CatalogSchema.CatalogTable.class).info.partitioning() == null
                    ? null : new ScannedColumn(TableReferences.idOf(scan), field);
            case Filter filter -> trace(filter.getInput(), field);
            case Project project -> !project.containsOver()
                    && project.getProjects().get(field) instanceof RexInputRef input
                    ? trace(project.getInput(), input.getIndex()) : null;
            case Aggregate aggregate -> field < aggregate.getGroupCount() && aggregate.getGroupSets().size() == 1
                    ? trace(aggregate.getInput(), aggregate.getGroupSet().nth(field)) : null;
            case Join join -> {
                int left = join.getLeft().getRowType().getFieldCount();
                yield field < left ? trace(join.getLeft(), field) : trace(join.getRight(), field - left);
            }
            default -> null;
        };
    }

    static TableInfo table(TableScan scan) {
        return scan.getTable().unwrap(CatalogSchema.CatalogTable.class).info;
    }
}
