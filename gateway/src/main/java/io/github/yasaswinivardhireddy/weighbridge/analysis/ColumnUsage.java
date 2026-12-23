package io.github.yasaswinivardhireddy.weighbridge.analysis;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.SetOp;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.rex.RexVisitorImpl;
import org.apache.calcite.util.ImmutableBitSet;

/** Finds the columns each table reference has to read. */
final class ColumnUsage {

    private final boolean keepUnused;
    private final Map<Integer, ImmutableBitSet> columns = new HashMap<>();

    private ColumnUsage(boolean keepUnused) {
        this.keepUnused = keepUnused;
    }

    /** Columns that contribute to the result. BigQuery only reads these. */
    static Map<Integer, ImmutableBitSet> read(RelNode plan) {
        return collect(plan, false);
    }

    /** Columns mentioned anywhere in the query, even in a subquery whose result is dropped. Used to check access. */
    static Map<Integer, ImmutableBitSet> mentioned(RelNode plan) {
        return collect(plan, true);
    }

    private static Map<Integer, ImmutableBitSet> collect(RelNode plan, boolean keepUnused) {
        ColumnUsage usage = new ColumnUsage(keepUnused);
        usage.visit(plan, all(plan));
        return usage.columns;
    }

    private void visit(RelNode node, ImmutableBitSet needed) {
        switch (node) {
            case TableScan scan -> columns.merge(TableReferences.idOf(scan), needed, ImmutableBitSet::union);
            case Project project -> {
                List<RexNode> expressions = keepUnused
                        ? project.getProjects()
                        : needed.toList().stream().map(project.getProjects()::get).toList();
                visit(project.getInput(), used(expressions, project.getVariablesSet()));
            }
            case Filter filter -> visit(filter.getInput(),
                    needed.union(used(List.of(filter.getCondition()), filter.getVariablesSet())));
            case Join join -> {
                int left = join.getLeft().getRowType().getFieldCount();
                ImmutableBitSet used = needed.union(used(List.of(join.getCondition()), join.getVariablesSet()));
                visit(join.getLeft(), used.intersect(ImmutableBitSet.range(left)));
                visit(join.getRight(), right(used, left));
            }
            case Correlate correlate -> {
                int left = correlate.getLeft().getRowType().getFieldCount();
                visit(correlate.getLeft(),
                        needed.intersect(ImmutableBitSet.range(left)).union(correlate.getRequiredColumns()));
                visit(correlate.getRight(), right(needed, left));
            }
            case Aggregate aggregate -> {
                ImmutableBitSet used = aggregate.getGroupSet();
                for (int i = 0; i < aggregate.getAggCallList().size(); i++) {
                    if (keepUnused || needed.get(aggregate.getGroupCount() + i)) {
                        used = used.union(arguments(aggregate.getAggCallList().get(i)));
                    }
                }
                visit(aggregate.getInput(), used);
            }
            case Sort sort -> visit(sort.getInput(), needed.union(ImmutableBitSet.of(
                    sort.getCollation().getFieldCollations().stream().map(RelFieldCollation::getFieldIndex).toList())));
            case SetOp setOp -> setOp.getInputs()
                    .forEach(input -> visit(input, setOp.all && setOp.kind.name().equals("UNION") ? needed : all(input)));
            default -> node.getInputs().forEach(input -> visit(input, all(input)));
        }
    }

    /** The input columns in some expressions, also when only a correlated subquery refers to them. */
    private ImmutableBitSet used(List<RexNode> expressions, Set<CorrelationId> variables) {
        List<RelNode> subqueries = new ArrayList<>();
        new RexVisitorImpl<Void>(true) {
            @Override
            public Void visitSubQuery(RexSubQuery subquery) {
                subqueries.add(subquery.rel);
                return super.visitSubQuery(subquery);
            }
        }.visitEach(expressions);
        ImmutableBitSet used = RelOptUtil.InputFinder.bits(expressions, null);
        for (RelNode subquery : subqueries) {
            visit(subquery, all(subquery));
            for (CorrelationId variable : variables) {
                used = used.union(RelOptUtil.correlationColumns(variable, subquery));
            }
        }
        return used;
    }

    private static ImmutableBitSet arguments(AggregateCall call) {
        ImmutableBitSet used = ImmutableBitSet.of(call.getArgList()).union(ImmutableBitSet.of(
                call.getCollation().getFieldCollations().stream().map(RelFieldCollation::getFieldIndex).toList()));
        return call.hasFilter() ? used.set(call.filterArg) : used;
    }

    private static ImmutableBitSet right(ImmutableBitSet used, int leftCount) {
        return used.except(ImmutableBitSet.range(leftCount)).shift(-leftCount);
    }

    private static ImmutableBitSet all(RelNode node) {
        return ImmutableBitSet.range(node.getRowType().getFieldCount());
    }
}
