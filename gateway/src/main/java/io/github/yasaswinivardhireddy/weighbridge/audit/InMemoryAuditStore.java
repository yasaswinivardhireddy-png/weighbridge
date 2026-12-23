package io.github.yasaswinivardhireddy.weighbridge.audit;

import io.github.yasaswinivardhireddy.weighbridge.advisor.LayoutAdvisor.PastScan;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Repository;

/** Forgets everything on restart. For tests and for running the gateway on a laptop without Cassandra. */
@Repository
@ConditionalOnProperty(name = "weighbridge.audit.store", havingValue = "memory")
class InMemoryAuditStore implements AuditStore {

    private final Map<UUID, AuditEvent> events = new ConcurrentHashMap<>();

    @Override
    public void save(AuditEvent event) {
        events.put(event.runId(), event);
    }

    @Override
    public List<PastQuery> queriesOf(String team, LocalDate day, int limit) {
        return on(day, day).filter(event -> event.team().equals(team)).limit(limit)
                .map(event -> new PastQuery(event.startedAt(), event.runId(), event.user(), event.outcome().name(),
                        event.reason(), event.sql(), event.estimatedBytes(), event.billedBytes())).toList();
    }

    @Override
    public List<ColumnRead> readsOf(String column, LocalDate day, int limit) {
        return on(day, day)
                .filter(event -> event.reads().stream().anyMatch(read -> read.restrictedColumns().contains(column)))
                .limit(limit)
                .map(event -> new ColumnRead(event.startedAt(), event.runId(), event.user(), event.team(),
                        event.outcome().name())).toList();
    }

    @Override
    public List<PastScan> scansOf(String table, LocalDate from, LocalDate to, int limit) {
        return on(from, to).filter(event -> event.outcome() != AuditEvent.Outcome.DENIED)
                .map(AuditEvent::reads).flatMap(Collection::stream).filter(read -> read.table().equals(table))
                .limit(limit).map(read -> new PastScan(read.columns(), read.predicates())).toList();
    }

    private Stream<AuditEvent> on(LocalDate from, LocalDate to) {
        return events.values().stream().filter(event -> {
            LocalDate day = LocalDate.ofInstant(event.startedAt(), ZoneOffset.UTC);
            return !day.isBefore(from) && !day.isAfter(to);
        }).sorted(Comparator.comparing(AuditEvent::startedAt).reversed());
    }
}
