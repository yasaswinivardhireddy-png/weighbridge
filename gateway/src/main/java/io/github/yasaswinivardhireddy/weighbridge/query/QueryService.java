package io.github.yasaswinivardhireddy.weighbridge.query;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.bigquery.BigQueryException;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.RestrictedColumn;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.Scan;
import io.github.yasaswinivardhireddy.weighbridge.analysis.SqlAnalyzer;
import io.github.yasaswinivardhireddy.weighbridge.audit.AuditEvent;
import io.github.yasaswinivardhireddy.weighbridge.audit.AuditEvent.Outcome;
import io.github.yasaswinivardhireddy.weighbridge.audit.AuditTrail;
import io.github.yasaswinivardhireddy.weighbridge.budget.Budgets;
import io.github.yasaswinivardhireddy.weighbridge.catalog.CatalogService;
import io.github.yasaswinivardhireddy.weighbridge.catalog.Partitioning;
import io.github.yasaswinivardhireddy.weighbridge.common.ApiException;
import io.github.yasaswinivardhireddy.weighbridge.common.WeighbridgeProperties;
import io.github.yasaswinivardhireddy.weighbridge.policy.ColumnGrants;
import io.github.yasaswinivardhireddy.weighbridge.query.QueryRuns.QueryRun;
import io.github.yasaswinivardhireddy.weighbridge.security.Caller;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/** Decides whether a query may run, runs it, and keeps its budget and audit trail right even when something fails. */
@Service
public class QueryService {

    /** BigQuery bills in whole megabytes, and at least ten per query. */
    private static final long MEGABYTE = 1024L * 1024;
    private static final long MINIMUM_BYTES = 10 * MEGABYTE;
    private static final BigDecimal TEBIBYTE = BigDecimal.valueOf(1L << 40);

    public record Problem(String code, String message) {
    }

    public record Check(boolean allowed, List<Problem> problems, String sql, boolean rewritten, long estimatedBytes,
                        BigDecimal estimatedCostUsd, long bytesAsWritten, QueryAnalysis analysis) {
    }

    public record Run(UUID id, String status, String sql, long estimatedBytes, Long billedBytes, String error,
                      List<String> columns, List<List<Object>> rows, boolean truncated) {
    }

    private static final Logger log = LoggerFactory.getLogger(QueryService.class);

    private final CatalogService catalog;
    private final ColumnGrants grants;
    private final Budgets budgets;
    private final QueryRuns runs;
    private final BigQueryJobs bigquery;
    private final AuditTrail audit;
    private final ObjectMapper json;
    private final MeterRegistry metrics;
    private final WeighbridgeProperties properties;
    private final Clock clock;

    QueryService(CatalogService catalog, ColumnGrants grants, Budgets budgets, QueryRuns runs, BigQueryJobs bigquery,
                 AuditTrail audit, ObjectMapper json, MeterRegistry metrics, WeighbridgeProperties properties,
                 Clock clock) {
        this.catalog = catalog;
        this.grants = grants;
        this.budgets = budgets;
        this.runs = runs;
        this.bigquery = bigquery;
        this.audit = audit;
        this.json = json;
        this.metrics = metrics;
        this.properties = properties;
        this.clock = clock;
    }

    /** Works out the cost and every reason the query cannot run, without running it. */
    public Check check(Caller caller, String sql, boolean rewrite) {
        SqlAnalyzer analyzer = catalog.analyzer();
        QueryAnalysis analysis = metrics.timer("weighbridge.analysis").record(() -> analyzer.analyze(sql, clock.instant()));
        boolean rewritten = rewrite && analysis.rewrittenSql() != null;
        String chosen = rewritten ? analysis.rewrittenSql() : sql;
        long bytes = Math.max(MINIMUM_BYTES, roundUp(properties.bigquery().dryRun() ? dryRun(chosen)
                : rewritten ? analysis.rewrittenBytes() : analysis.estimatedBytes()));
        List<Problem> problems = new ArrayList<>(accessProblems(caller, analysis));
        problems.addAll(partitionProblems(analyzer, analysis, rewritten));
        problems.addAll(budgetProblems(caller, bytes));
        return new Check(problems.isEmpty(), problems, chosen, rewritten, bytes, cost(bytes),
                Math.max(MINIMUM_BYTES, roundUp(analysis.estimatedBytes())), analysis);
    }

    /**
     * Runs the query. The same {@code key} with the same query returns the first run instead of starting, and paying
     * for, another.
     */
    public Run run(Caller caller, String key, String sql, boolean rewrite) {
        UUID id = key == null ? UUID.randomUUID() : UUID.nameUUIDFromBytes(
                String.join("\n", caller.team(), caller.user(), key, sql).getBytes(StandardCharsets.UTF_8));
        Optional<QueryRun> earlier = runs.find(id);
        if (earlier.isPresent()) {
            return resume(earlier.get());
        }
        Check check = check(caller, sql, rewrite);
        Instant now = clock.instant();
        AuditEvent event = AuditEvent.started(id, now, caller.user(), caller.team(), check.sql(), check.estimatedBytes(),
                check.analysis());
        if (!check.allowed()) {
            throw refuse(event, check.problems(), check);
        }
        QueryRun run = new QueryRun(id, caller.team(), caller.user(), LocalDate.ofInstant(now, ZoneOffset.UTC),
                check.sql(), "RUNNING", check.estimatedBytes(), null, null, write(event), now);
        switch (runs.admit(run)) {
            case ALREADY_STARTED -> {
                return resume(run);
            }
            case OVER_BUDGET -> throw refuse(event, budgetProblems(caller, check.estimatedBytes()), check);
            case ADMITTED -> { }
        }
        try {
            audit.record(event);
            bigquery.start(id, caller.team(), check.sql(), check.estimatedBytes());
        } catch (ApiException e) {
            runs.cancel(run); // Nothing happened yet, so a retry with the same key may start from scratch.
            throw e;
        } catch (BigQueryException e) {
            if (e.isRetryable()) { // The job may exist. The sweeper or a retry with the same key finds out.
                throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "bigquery_unavailable", e.getMessage(),
                        Map.of("runId", id));
            }
            end(run, 0, e.getMessage());
            throw new ApiException(HttpStatus.UNPROCESSABLE_ENTITY, "query_failed", e.getMessage(), Map.of("runId", id));
        }
        if (check.rewritten()) {
            metrics.counter("weighbridge.bytes.avoided").increment(check.bytesAsWritten() - check.estimatedBytes());
        }
        return resume(run);
    }

    public Run find(Caller caller, UUID id) {
        return runs.find(id).filter(run -> run.team().equals(caller.team())).map(this::resume).orElseThrow(() ->
                new ApiException(HttpStatus.NOT_FOUND, "unknown_run", "Your team has no run with this id."));
    }

    /** Waits for the job, settles the budget, and returns the rows. */
    private Run resume(QueryRun run) {
        if (run.status().equals("FAILED")) {
            return new Run(run.id(), "FAILED", run.sql(), run.estimatedBytes(), run.billedBytes(), run.error(), List.of(),
                    List.of(), false);
        }
        try {
            Optional<BigQueryJobs.Finished> finished = bigquery.await(run.id(), properties.bigquery().maxWait());
            if (finished.isEmpty()) {
                return new Run(run.id(), "RUNNING", run.sql(), run.estimatedBytes(), null, null, List.of(), List.of(), false);
            }
            BigQueryJobs.Finished job = finished.get();
            end(run, job.billedBytes(), job.error());
            return new Run(run.id(), job.error() == null ? "SUCCEEDED" : "FAILED", run.sql(), run.estimatedBytes(),
                    job.billedBytes(), job.error(), job.columns(), job.rows(), job.truncated());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "shutting_down", "Ask again with the same run id.",
                    Map.of("runId", run.id()));
        }
    }

    /** Cleans up after a gateway that stopped halfway, so that no reservation is held for ever. */
    @Scheduled(fixedDelayString = "${weighbridge.sweep-interval:30s}")
    void settleAbandonedRuns() {
        for (QueryRun run : runs.runningSince(clock.instant().minus(properties.reservationLease()))) {
            try {
                if (!bigquery.exists(run.id())) {
                    end(run, 0, "the query never reached BigQuery");
                } else {
                    bigquery.await(run.id(), Duration.ZERO).ifPresent(job -> end(run, job.billedBytes(), job.error()));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                log.warn("Run {} could not be settled yet: {}", run.id(), e.getMessage());
            }
        }
    }

    private void end(QueryRun run, long billedBytes, String error) {
        if (!runs.finish(run, billedBytes, error)) {
            return;
        }
        metrics.counter("weighbridge.queries", "outcome", error == null ? "succeeded" : "failed").increment();
        try {
            AuditEvent event = json.readValue(run.audit(), AuditEvent.class);
            audit.record(event.with(error == null ? Outcome.SUCCEEDED : Outcome.FAILED, error, billedBytes));
        } catch (ApiException | JsonProcessingException e) {
            log.error("The end of run {} is missing from the audit trail; its start is recorded", run.id(), e);
        }
    }

    private ApiException refuse(AuditEvent event, List<Problem> problems, Check check) {
        audit.record(event.with(Outcome.DENIED, String.join(", ", problems.stream().map(Problem::code).toList()), 0));
        metrics.counter("weighbridge.queries", "outcome", "denied").increment();
        boolean overBudget = problems.stream().allMatch(problem -> problem.code().equals("budget_exhausted"));
        return new ApiException(overBudget ? HttpStatus.TOO_MANY_REQUESTS : HttpStatus.FORBIDDEN,
                problems.get(0).code(), problems.get(0).message(), Map.of("problems", problems, "check", check));
    }

    private List<Problem> accessProblems(Caller caller, QueryAnalysis analysis) {
        List<RestrictedColumn> restricted =
                analysis.scans().stream().map(Scan::restrictedColumns).flatMap(List::stream).distinct().toList();
        if (restricted.isEmpty()) {
            return List.of();
        }
        Set<String> readable = grants.tagsReadableBy(caller.team());
        return restricted.stream().filter(column -> !readable.contains(column.policyTag()))
                .map(column -> new Problem("restricted_column",
                        "Team %s may not read %s (%s). Leave it out, or ask a data steward for a grant."
                                .formatted(caller.team(), column.column(), column.policyTag())))
                .toList();
    }

    private static List<Problem> partitionProblems(SqlAnalyzer analyzer, QueryAnalysis analysis, boolean rewritten) {
        return analysis.scans().stream()
                .filter(scan -> scan.partitions() > 1
                        && (rewritten ? scan.partitionsNeeded() : scan.partitionsRead()) == scan.partitions())
                .map(scan -> analyzer.catalog().table(scan.table()).orElseThrow())
                .filter(table -> table.partitioning().filterRequired())
                .map(table -> new Problem("partition_filter_required", "%s requires a filter on %s."
                        .formatted(table.qualifiedName(), table.partitioning().column())))
                .distinct().toList();
    }

    private List<Problem> budgetProblems(Caller caller, long bytes) {
        Optional<Budgets.Budget> budget = budgets.find(caller.team(), LocalDate.ofInstant(clock.instant(), ZoneOffset.UTC));
        if (budget.isEmpty()) {
            return List.of(new Problem("no_budget", "Team " + caller.team() + " has no budget yet."));
        }
        if (bytes > budget.get().perQueryBytes()) {
            return List.of(new Problem("query_too_large", "The query reads %s, and one query may read %s."
                    .formatted(size(bytes), size(budget.get().perQueryBytes()))));
        }
        if (bytes > budget.get().remainingBytes()) {
            return List.of(new Problem("budget_exhausted", "The query reads %s, and team %s has %s left today."
                    .formatted(size(bytes), caller.team(), size(budget.get().remainingBytes()))));
        }
        return List.of();
    }

    private long dryRun(String sql) {
        try {
            return bigquery.dryRun(sql);
        } catch (BigQueryException e) {
            throw e.isRetryable()
                    ? new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "bigquery_unavailable", e.getMessage())
                    : new ApiException(HttpStatus.UNPROCESSABLE_ENTITY, "invalid_query", e.getMessage());
        }
    }

    private BigDecimal cost(long bytes) {
        return properties.pricePerTib().multiply(BigDecimal.valueOf(bytes)).divide(TEBIBYTE, MathContext.DECIMAL64)
                .setScale(6, RoundingMode.HALF_UP);
    }

    private static long roundUp(long bytes) {
        return Math.ceilDiv(bytes, MEGABYTE) * MEGABYTE;
    }

    static String size(long bytes) {
        String[] units = {"B", "KB", "MB", "GB", "TB", "PB"};
        double value = bytes;
        int unit = 0;
        while (value >= 1024 && unit < units.length - 1) {
            value /= 1024;
            unit++;
        }
        return "%.1f %s".formatted(value, units[unit]);
    }

    private String write(AuditEvent event) {
        try {
            return json.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}
