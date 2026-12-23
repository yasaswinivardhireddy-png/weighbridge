package io.github.yasaswinivardhireddy.weighbridge.analysis;

import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.Finding;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.Rule;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.Scan;
import io.github.yasaswinivardhireddy.weighbridge.catalog.Catalog;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.calcite.adapter.java.JavaTypeFactory;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelVisitor;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.util.ImmutableBitSet;

/**
 * Estimates what a BigQuery query will read, explains why, and adds the partition filters the author left out.
 *
 * <p>The estimate follows BigQuery's on-demand billing: the logical size of the columns a query uses, in the
 * partitions it cannot skip, with a minimum of 10 MB per table. Clustering is left out, because BigQuery itself only
 * knows its effect after the query has run.
 */
public final class SqlAnalyzer {

    private final Catalog catalog;
    private final QueryPlanner planner;

    public SqlAnalyzer(Catalog catalog) {
        this.catalog = catalog;
        this.planner = new QueryPlanner(catalog);
    }

    public Catalog catalog() {
        return catalog;
    }

    /** One scan in the plan with the filter that applies to it. A reference inside a WITH clause can have several. */
    record PlannedScan(TableScan scan, RexNode filter) {
    }

    private record Replacement(int start, int end, String text) {
    }

    public QueryAnalysis analyze(String sql, Instant now) {
        QueryPlanner.Plan plan = planner.plan(sql);
        RexBuilder rex = plan.optimized().getCluster().getRexBuilder();
        EvaluationContext context = new EvaluationContext((JavaTypeFactory) rex.getTypeFactory(), now);
        Map<Integer, ImmutableBitSet> read = ColumnUsage.read(plan.optimized());
        Map<Integer, ImmutableBitSet> mentioned = ColumnUsage.mentioned(plan.complete());
        JoinedDates joins = JoinedDates.in(plan.optimized(), context);

        List<Scan> scans = new ArrayList<>();
        List<Finding> findings = new ArrayList<>();
        List<Replacement> replacements = new ArrayList<>();
        scansByReference(plan.optimized()).forEach((id, planned) -> {
            TableReading reading = new TableReading(id, planned, read.get(id), mentioned.get(id), joins, rex, context);
            scans.add(reading.scan());
            if (reading.finding() != null) {
                findings.add(reading.finding());
            }
            if (reading.filter() != null) {
                TableReferences.Reference reference = plan.references().get(id);
                SqlParserPos position = reference.position();
                int start = SourceText.offset(plan.sql(), position.getLineNum(), position.getColumnNum());
                int end = SourceText.offset(plan.sql(), position.getEndLineNum(), position.getEndColumnNum()) + 1;
                replacements.add(new Replacement(start, end,
                        reading.filteredTable(plan.sql().substring(start, end), reference.impliedAlias())));
            }
        });
        if (plan.references().hasSelectStar()) {
            findings.add(new Finding(Rule.SELECT_STAR, null,
                    "SELECT * reads every column. BigQuery bills per column, so name the ones you need."));
        }
        long estimated = scans.stream().mapToLong(Scan::bytes).sum();
        if (replacements.isEmpty()) {
            return new QueryAnalysis(estimated, null, estimated, scans, findings);
        }
        return new QueryAnalysis(estimated, replace(plan.sql(), replacements),
                scans.stream().mapToLong(Scan::bytesNeeded).sum(), scans, findings);
    }

    private static Map<Integer, List<PlannedScan>> scansByReference(RelNode plan) {
        Map<Integer, List<PlannedScan>> scans = new TreeMap<>();
        new RelVisitor() {
            @Override
            public void visit(RelNode node, int ordinal, RelNode parent) {
                if (node instanceof TableScan scan) {
                    RexNode filter = parent instanceof Filter above ? above.getCondition() : null;
                    scans.computeIfAbsent(TableReferences.idOf(scan), id -> new ArrayList<>())
                            .add(new PlannedScan(scan, filter));
                }
                super.visit(node, ordinal, parent);
            }
        }.go(plan);
        return scans;
    }

    /** Works from the end of the text, so earlier offsets stay valid. */
    private static String replace(String sql, List<Replacement> replacements) {
        StringBuilder result = new StringBuilder(sql);
        replacements.stream()
                .sorted((a, b) -> Integer.compare(b.start(), a.start()))
                .forEach(replacement -> result.replace(replacement.start(), replacement.end(), replacement.text()));
        return result.toString();
    }
}
