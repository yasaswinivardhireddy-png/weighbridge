package io.github.yasaswinivardhireddy.weighbridge.audit;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.BatchStatementBuilder;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.yasaswinivardhireddy.weighbridge.advisor.LayoutAdvisor.PastScan;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.ColumnPredicate;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Repository;

/**
 * Keeps 400 days of history. Partitions are one day of one team, column or table, so they stay small however long the
 * history gets, and time-windowed compaction drops expired days as whole files.
 */
@Repository
@ConditionalOnProperty(name = "weighbridge.audit.store", havingValue = "cassandra", matchIfMissing = true)
class CassandraAuditStore implements AuditStore, DisposableBean {

    private static final String KEEP_400_DAYS = " AND default_time_to_live = 34560000 AND compaction = {"
            + "'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'DAYS', 'compaction_window_size': 7}";
    private static final TypeReference<List<ColumnPredicate>> PREDICATES = new TypeReference<>() { };

    private final CqlSession session;
    private final ObjectMapper json;
    private final PreparedStatement saveQuery;
    private final PreparedStatement saveColumnRead;
    private final PreparedStatement saveScan;
    private final PreparedStatement findQueries;
    private final PreparedStatement findColumnReads;
    private final PreparedStatement findScans;

    CassandraAuditStore(ObjectMapper json,
                        @Value("${weighbridge.audit.cassandra.host:localhost}") String host,
                        @Value("${weighbridge.audit.cassandra.port:9042}") int port,
                        @Value("${weighbridge.audit.cassandra.datacenter:datacenter1}") String datacenter,
                        @Value("${weighbridge.audit.cassandra.replication:{'class': 'SimpleStrategy', "
                                + "'replication_factor': 1}}") String replication) {
        this.json = json;
        this.session = CqlSession.builder().addContactPoint(new InetSocketAddress(host, port))
                .withLocalDatacenter(datacenter).build();
        session.execute("CREATE KEYSPACE IF NOT EXISTS weighbridge WITH replication = " + replication);
        session.execute("""
                CREATE TABLE IF NOT EXISTS weighbridge.queries_by_team (
                  team text, day date, at timestamp, run_id uuid, username text, outcome text, reason text, sql text,
                  estimated_bytes bigint, billed_bytes bigint, PRIMARY KEY ((team, day), at, run_id))
                WITH CLUSTERING ORDER BY (at DESC, run_id ASC)""" + KEEP_400_DAYS);
        session.execute("""
                CREATE TABLE IF NOT EXISTS weighbridge.reads_by_column (
                  column_name text, day date, at timestamp, run_id uuid, username text, team text, outcome text,
                  PRIMARY KEY ((column_name, day), at, run_id))
                WITH CLUSTERING ORDER BY (at DESC, run_id ASC)""" + KEEP_400_DAYS);
        session.execute("""
                CREATE TABLE IF NOT EXISTS weighbridge.scans_by_table (
                  table_name text, day date, run_id uuid, scan int, columns list<text>, predicates text,
                  PRIMARY KEY ((table_name, day), run_id, scan))
                WITH CLUSTERING ORDER BY (run_id ASC, scan ASC)""" + KEEP_400_DAYS);
        this.saveQuery = session.prepare("INSERT INTO weighbridge.queries_by_team (team, day, at, run_id, username, "
                + "outcome, reason, sql, estimated_bytes, billed_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
        this.saveColumnRead = session.prepare("INSERT INTO weighbridge.reads_by_column (column_name, day, at, run_id, "
                + "username, team, outcome) VALUES (?, ?, ?, ?, ?, ?, ?)");
        this.saveScan = session.prepare("INSERT INTO weighbridge.scans_by_table (table_name, day, run_id, scan, "
                + "columns, predicates) VALUES (?, ?, ?, ?, ?, ?)");
        this.findQueries = session.prepare("SELECT at, run_id, username, outcome, reason, sql, estimated_bytes, "
                + "billed_bytes FROM weighbridge.queries_by_team WHERE team = ? AND day = ? LIMIT ?");
        this.findColumnReads = session.prepare("SELECT at, run_id, username, team, outcome "
                + "FROM weighbridge.reads_by_column WHERE column_name = ? AND day = ? LIMIT ?");
        this.findScans = session.prepare("SELECT columns, predicates FROM weighbridge.scans_by_table "
                + "WHERE table_name = ? AND day = ? LIMIT ?");
    }

    /** A logged batch, so the three tables cannot disagree after a failure. */
    @Override
    public void save(AuditEvent event) {
        LocalDate day = LocalDate.ofInstant(event.startedAt(), ZoneOffset.UTC);
        BatchStatementBuilder batch = new BatchStatementBuilder(BatchType.LOGGED);
        batch.addStatement(saveQuery.bind(event.team(), day, event.startedAt(), event.runId(), event.user(),
                event.outcome().name(), event.reason(), event.sql(), event.estimatedBytes(), event.billedBytes()));
        for (int i = 0; i < event.reads().size(); i++) {
            AuditEvent.TableRead read = event.reads().get(i);
            for (String column : read.restrictedColumns()) {
                batch.addStatement(saveColumnRead.bind(column, day, event.startedAt(), event.runId(), event.user(),
                        event.team(), event.outcome().name()));
            }
            if (event.outcome() != AuditEvent.Outcome.DENIED) {
                batch.addStatement(saveScan.bind(read.table(), day, event.runId(), i, read.columns(),
                        write(read.predicates())));
            }
        }
        session.execute(batch.build());
    }

    @Override
    public List<PastQuery> queriesOf(String team, LocalDate day, int limit) {
        return session.execute(findQueries.bind(team, day, limit)).map(row -> new PastQuery(row.getInstant("at"),
                row.getUuid("run_id"), row.getString("username"), row.getString("outcome"), row.getString("reason"),
                row.getString("sql"), row.getLong("estimated_bytes"), row.getLong("billed_bytes"))).all();
    }

    @Override
    public List<ColumnRead> readsOf(String column, LocalDate day, int limit) {
        return session.execute(findColumnReads.bind(column, day, limit)).map(row -> new ColumnRead(row.getInstant("at"),
                row.getUuid("run_id"), row.getString("username"), row.getString("team"), row.getString("outcome"))).all();
    }

    @Override
    public List<PastScan> scansOf(String table, LocalDate from, LocalDate to, int limit) {
        List<PastScan> scans = new ArrayList<>();
        for (LocalDate day = to; !day.isBefore(from) && scans.size() < limit; day = day.minusDays(1)) {
            scans.addAll(session.execute(findScans.bind(table, day, limit - scans.size())).map(row ->
                    new PastScan(row.getList("columns", String.class), read(row.getString("predicates")))).all());
        }
        return scans;
    }

    @Override
    public void destroy() {
        session.close();
    }

    private String write(List<ColumnPredicate> predicates) {
        try {
            return json.writeValueAsString(predicates);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }

    private List<ColumnPredicate> read(String predicates) {
        try {
            return json.readValue(predicates, PREDICATES);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}
