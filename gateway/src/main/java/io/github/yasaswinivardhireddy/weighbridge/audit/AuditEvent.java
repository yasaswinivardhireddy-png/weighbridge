package io.github.yasaswinivardhireddy.weighbridge.audit;

import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.ColumnPredicate;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.RestrictedColumn;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Who asked to read what, and what came of it. All events of one run share {@code runId} and {@code startedAt}, so a
 * later event updates the stored record instead of adding another.
 */
public record AuditEvent(UUID runId, Instant startedAt, String user, String team, Outcome outcome, String reason,
                         String sql, long estimatedBytes, long billedBytes, List<TableRead> reads) {

    public enum Outcome { DENIED, STARTED, SUCCEEDED, FAILED }

    public record TableRead(String table, List<String> columns, List<String> restrictedColumns,
                            List<ColumnPredicate> predicates) {
    }

    public static AuditEvent started(UUID runId, Instant at, String user, String team, String sql, long estimatedBytes,
                                     QueryAnalysis analysis) {
        List<TableRead> reads = analysis.scans().stream()
                .map(scan -> new TableRead(scan.table(), scan.columns(),
                        scan.restrictedColumns().stream().map(RestrictedColumn::column).toList(), scan.predicates()))
                .toList();
        return new AuditEvent(runId, at, user, team, Outcome.STARTED, null, sql, estimatedBytes, 0, reads);
    }

    public AuditEvent with(Outcome outcome, String reason, long billedBytes) {
        return new AuditEvent(runId, startedAt, user, team, outcome, reason, sql, estimatedBytes, billedBytes, reads);
    }
}
