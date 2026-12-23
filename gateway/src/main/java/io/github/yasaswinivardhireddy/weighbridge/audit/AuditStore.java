package io.github.yasaswinivardhireddy.weighbridge.audit;

import io.github.yasaswinivardhireddy.weighbridge.advisor.LayoutAdvisor.PastScan;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

/** The query history. Each method matches one table in Cassandra, laid out for exactly that question. */
public interface AuditStore {

    record PastQuery(Instant at, UUID runId, String user, String outcome, String reason, String sql,
                     long estimatedBytes, long billedBytes) {
    }

    record ColumnRead(Instant at, UUID runId, String user, String team, String outcome) {
    }

    /** Saving the same event twice leaves one record, so Kafka may deliver it more than once. */
    void save(AuditEvent event);

    List<PastQuery> queriesOf(String team, LocalDate day, int limit);

    /** Who read, or tried to read, a restricted column. */
    List<ColumnRead> readsOf(String column, LocalDate day, int limit);

    List<PastScan> scansOf(String table, LocalDate from, LocalDate to, int limit);
}
