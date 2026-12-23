package io.github.yasaswinivardhireddy.weighbridge.query;

import io.github.yasaswinivardhireddy.weighbridge.budget.Budgets;
import java.sql.Date;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.interceptor.TransactionAspectSupport;

/** Runs in progress and their budget reservations, which always change together. */
@Repository
public class QueryRuns {

    public record QueryRun(UUID id, String team, String username, LocalDate day, String sql, String status,
                           long estimatedBytes, Long billedBytes, String error, String audit, Instant startedAt) {
    }

    enum Admission { ADMITTED, ALREADY_STARTED, OVER_BUDGET }

    private static final String COLUMNS =
            "id, team, username, day, sql, status, estimated_bytes, billed_bytes, error, audit, started_at";

    private final JdbcClient jdbc;
    private final Budgets budgets;
    private final Clock clock;

    QueryRuns(JdbcClient jdbc, Budgets budgets, Clock clock) {
        this.jdbc = jdbc;
        this.budgets = budgets;
        this.clock = clock;
    }

    /** Stores the run and reserves its bytes, or does neither. */
    @Transactional
    public Admission admit(QueryRun run) {
        int added = jdbc.sql("""
                INSERT INTO query_runs (id, team, username, day, sql, status, estimated_bytes, audit, started_at)
                VALUES (:id, :team, :user, :day, :sql, 'RUNNING', :bytes, CAST(:audit AS jsonb), :started)
                ON CONFLICT (id) DO NOTHING""")
                .param("id", run.id()).param("team", run.team()).param("user", run.username())
                .param("day", Date.valueOf(run.day())).param("sql", run.sql()).param("bytes", run.estimatedBytes())
                .param("audit", run.audit()).param("started", utc(run.startedAt())).update();
        if (added == 0) {
            return Admission.ALREADY_STARTED;
        }
        if (!budgets.reserve(run.team(), run.day(), run.estimatedBytes())) {
            TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
            return Admission.OVER_BUDGET;
        }
        return Admission.ADMITTED;
    }

    /**
     * Ends the run and settles its budget. The request and the sweeper may both get here; only the first one counts.
     */
    @Transactional
    public boolean finish(QueryRun run, long billedBytes, String error) {
        int ended = jdbc.sql("""
                UPDATE query_runs SET status = :status, billed_bytes = :billed, error = :error, finished_at = :now
                WHERE id = :id AND status = 'RUNNING'""")
                .param("status", error == null ? "SUCCEEDED" : "FAILED").param("billed", billedBytes)
                .param("error", error).param("now", utc(clock.instant())).param("id", run.id()).update();
        if (ended == 1) {
            budgets.settle(run.team(), run.day(), run.estimatedBytes(), billedBytes);
        }
        return ended == 1;
    }

    /** Forgets a run that never started and gives its reservation back. */
    @Transactional
    public void cancel(QueryRun run) {
        if (jdbc.sql("DELETE FROM query_runs WHERE id = :id AND status = 'RUNNING'").param("id", run.id()).update() == 1) {
            budgets.settle(run.team(), run.day(), run.estimatedBytes(), 0);
        }
    }

    public Optional<QueryRun> find(UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM query_runs WHERE id = :id").param("id", id)
                .query(QueryRun.class).optional();
    }

    List<QueryRun> runningSince(Instant before) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM query_runs WHERE status = 'RUNNING' AND started_at < :before "
                + "ORDER BY started_at LIMIT 100").param("before", utc(before)).query(QueryRun.class).list();
    }

    private static OffsetDateTime utc(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }
}
