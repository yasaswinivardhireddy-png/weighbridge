package io.github.yasaswinivardhireddy.weighbridge.analysis;

import java.time.LocalDate;
import java.util.List;

/**
 * What a query reads and what it costs.
 *
 * @param estimatedBytes bytes BigQuery is expected to process for the query as written
 * @param rewrittenSql   the same query with the missing partition filters added, or null when there is nothing to add
 * @param rewrittenBytes bytes for the rewritten query, or {@code estimatedBytes} when there is no rewrite
 */
public record QueryAnalysis(long estimatedBytes, String rewrittenSql, long rewrittenBytes, List<Scan> scans,
                            List<Finding> findings) {

    /**
     * One reference to a table.
     *
     * @param columns           columns whose data is read
     * @param restrictedColumns columns mentioned in the query that carry a policy tag
     * @param partitions        partitions in the table, 0 when it is not partitioned
     * @param partitionsRead    partitions BigQuery reads for the query as written
     * @param partitionsNeeded  partitions that can contribute to the result
     */
    public record Scan(String table, List<String> columns, List<RestrictedColumn> restrictedColumns, int partitions,
                       int partitionsRead, int partitionsNeeded, long bytes, long bytesNeeded,
                       List<ColumnPredicate> predicates) {
    }

    public record RestrictedColumn(String column, String policyTag) {
    }

    public enum PredicateKind { EQUALITY, RANGE }

    /**
     * A condition on one column, kept for the layout advisor.
     *
     * @param selectivity estimated share of rows that match, between 0 and 1
     * @param from        first matching day of a temporal column, or null
     * @param to          last matching day of a temporal column, or null
     */
    public record ColumnPredicate(String column, PredicateKind kind, double selectivity, LocalDate from, LocalDate to) {
    }

    public enum Rule {
        /** The query does not filter the partitioning column at all. */
        PARTITION_FILTER_MISSING,
        /** There is a filter on the partitioning column, but in a form that BigQuery cannot use to skip partitions. */
        PARTITION_FILTER_IGNORED,
        /** The dates are limited by a joined table, which BigQuery only knows once the query runs. */
        PARTITION_FILTER_IN_JOIN,
        /** SELECT * reads every column. */
        SELECT_STAR
    }

    public record Finding(Rule rule, String table, String message) {
    }
}
