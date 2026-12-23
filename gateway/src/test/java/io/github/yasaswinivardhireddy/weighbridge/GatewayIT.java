package io.github.yasaswinivardhireddy.weighbridge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.Clustering;
import com.google.cloud.bigquery.DatasetInfo;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TimePartitioning;
import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import io.github.yasaswinivardhireddy.weighbridge.support.Workload;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Runs the whole gateway against a GoogleSQL engine (bigquery-emulator), Kafka and PostgreSQL. Set BIGQUERY_HOST and
 * KAFKA_BOOTSTRAP_SERVERS to use other servers than localhost, and AUDIT_STORE=cassandra to include Cassandra.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    "weighbridge.jwt-secret=" + GatewayIT.SECRET,
    "weighbridge.bigquery.dry-run=false",
    "weighbridge.reservation-lease=1s",
    "weighbridge.sweep-interval=500ms",
    "weighbridge.catalog-refresh=1h"})
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class GatewayIT {

    static final String SECRET = "a-test-secret-that-is-long-enough-for-hs256";
    private static final int LINES_PER_DAY = 12;
    private static final long GB = 1L << 30;
    private static final String ONE_DAY = "SELECT COUNT(*) AS lines FROM retail.sales WHERE sale_date = '2026-11-27'";
    private static final String EMAILS =
            "SELECT COUNT(DISTINCT loyalty_email) AS members FROM retail.sales WHERE sale_date = '2026-11-27'";

    private static EmbeddedPostgres postgres;

    @Autowired
    private TestRestTemplate http;
    @Autowired
    private BigQuery bigquery;
    @Autowired
    private JdbcTemplate jdbc;
    @Autowired
    private ObjectMapper json;

    private String team;

    @DynamicPropertySource
    static void servers(DynamicPropertyRegistry registry) throws IOException {
        postgres = EmbeddedPostgres.start();
        registry.add("spring.datasource.url", () -> postgres.getJdbcUrl("postgres", "postgres"));
        registry.add("spring.datasource.username", () -> "postgres");
        registry.add("weighbridge.bigquery.host", () -> env("BIGQUERY_HOST", "http://localhost:9050"));
        registry.add("weighbridge.audit.store", () -> env("AUDIT_STORE", "memory"));
        String topic = "query-audit-" + UUID.randomUUID();
        registry.add("weighbridge.audit.topic", () -> topic);
    }

    @BeforeAll
    void loadRetailTables() throws InterruptedException {
        if (bigquery.getDataset("retail") == null) {
            bigquery.create(DatasetInfo.of("retail"));
        }
        for (String statement : Workload.tables(LINES_PER_DAY)) {
            bigquery.query(QueryJobConfiguration.of(statement));
        }
        // The emulator accepts PARTITION BY and CLUSTER BY but does not report them, so they are set again here.
        Table sales = bigquery.getTable("retail", "sales");
        sales.toBuilder().setDefinition(StandardTableDefinition.newBuilder()
                .setSchema(sales.getDefinition().getSchema())
                .setTimePartitioning(TimePartitioning.newBuilder(TimePartitioning.Type.DAY).setField("sale_date")
                        .setRequirePartitionFilter(true).build())
                .setClustering(Clustering.newBuilder().setFields(List.of("store_id", "item_id")).build())
                .build()).build().update();
        assertThat(call(HttpMethod.POST, "/v1/tables/refresh", "platform", "admin", null).getStatusCode())
                .isEqualTo(HttpStatus.OK);
    }

    @BeforeEach
    void newTeamWithABudget() {
        team = "team-" + UUID.randomUUID();
        setBudget(100 * GB, 10 * GB);
    }

    @Test
    void discoversTablesTheirLayoutAndTheirStatistics() {
        JsonNode sales = body(call(HttpMethod.GET, "/v1/tables", team, null, null)).findParents("name").stream()
                .filter(table -> table.get("name").asText().equals("retail.sales")).findFirst().orElseThrow();

        assertThat(sales.get("rows").asLong()).isEqualTo(730L * LINES_PER_DAY);
        assertThat(sales.get("partitions").asInt()).isEqualTo(730);
        assertThat(sales.get("partitionedBy").asText()).isEqualTo("sale_date");
        assertThat(sales.get("clusteredBy")).extracting(JsonNode::asText).containsExactly("store_id", "item_id");
        assertThat(sales.get("restrictedColumns")).extracting(JsonNode::asText).containsExactly("loyalty_email");
    }

    /** The promise that matters most: the cheaper query gives the same answer. */
    @Test
    void rewrittenQueriesReturnTheSameRows() {
        int rewritten = 0;
        for (Map.Entry<String, String> query : Workload.queries().entrySet()) {
            JsonNode check = body(post("/v1/queries/check", team, sql(query.getValue(), true)));
            assertThat(check.at("/analysis/scans")).as(query.getKey()).isNotEmpty();
            rewritten += check.get("rewritten").asBoolean() ? 1 : 0;
            ResponseEntity<String> response = post("/v1/queries", team, sql(query.getValue(), true));
            assertThat(response.getStatusCode()).as(query.getKey() + ": " + response.getBody()).isEqualTo(HttpStatus.OK);
            assertThat(body(response).get("rows")).as(query.getKey()).isNotEmpty().isEqualTo(direct(query.getValue()));
        }
        assertThat(rewritten).isEqualTo(12);
    }

    @Test
    void needsAGrantForRestrictedColumns() {
        ResponseEntity<String> denied = post("/v1/queries", team, sql(EMAILS, true));
        assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(body(denied).get("code").asText()).isEqualTo("restricted_column");

        ResponseEntity<String> grant = grant(Instant.now().plus(Duration.ofHours(1)));
        assertThat(grant.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(post("/v1/queries", team, sql(EMAILS, true)).getStatusCode()).isEqualTo(HttpStatus.OK);

        call(HttpMethod.DELETE, "/v1/grants/" + body(grant).get("id").asText(), "governance", "steward", null);
        assertThat(post("/v1/queries", team, sql(EMAILS, true)).getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            JsonNode reads = body(call(HttpMethod.GET, "/v1/audit/columns/retail.sales.loyalty_email?limit=1000",
                    "security", "auditor", null));
            assertThat(reads).filteredOn(read -> read.get("team").asText().equals(team))
                    .extracting(read -> read.get("outcome").asText()).containsExactly("DENIED", "SUCCEEDED", "DENIED");
        });
    }

    @Test
    void grantsExpireByThemselves() {
        grant(Instant.now().plusSeconds(2));
        assertThat(post("/v1/queries/check", team, sql(EMAILS, true)).getBody()).contains("\"allowed\":true");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(post("/v1/queries/check", team, sql(EMAILS, true)).getBody()).contains("\"allowed\":false"));
    }

    @Test
    void nobodyApprovesAccessForTheirOwnTeam() {
        Map<String, Object> request = Map.of("team", team, "policyTag", "pii.email", "reason", "curious",
                "expiresAt", Instant.now().plusSeconds(60).toString());

        assertThat(call(HttpMethod.POST, "/v1/grants", team, "steward", request).getStatusCode())
                .isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(call(HttpMethod.POST, "/v1/grants", "governance", null, request).getStatusCode())
                .isEqualTo(HttpStatus.FORBIDDEN);
    }

    /** 50 queries at once with a budget for 10. BigQuery bills at least 10 MB for each. */
    @Test
    void parallelQueriesCannotOverspend() throws Exception {
        setBudget(100L << 20, GB);
        List<HttpStatus> results = new ArrayList<>();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<HttpStatus>> futures = IntStream.range(0, 50).mapToObj(i -> pool.submit(() ->
                    HttpStatus.valueOf(call(HttpMethod.POST, "/v1/queries", team, null, sql(ONE_DAY, true), Map.of())
                            .getStatusCode().value()))).toList();
            for (Future<HttpStatus> future : futures) {
                results.add(future.get());
            }
        }

        // The emulator bills nothing, so finished queries free their reservation and more than ten may get through.
        assertThat(results).allMatch(status -> status == HttpStatus.OK || status == HttpStatus.TOO_MANY_REQUESTS);
        assertThat(results).filteredOn(HttpStatus.OK::equals).hasSizeGreaterThanOrEqualTo(10);
        Map<String, Object> usage = jdbc.queryForMap("SELECT * FROM daily_usage WHERE team = ?", team);
        assertThat((Long) usage.get("reserved_bytes")).isZero();
    }

    @Test
    void refusesWhatDoesNotFitTheBudget() {
        setBudget(5L << 20, GB);
        ResponseEntity<String> exhausted = post("/v1/queries", team, sql(ONE_DAY, true));
        assertThat(exhausted.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        assertThat(body(exhausted).get("code").asText()).isEqualTo("budget_exhausted");

        setBudget(GB, 5L << 20);
        ResponseEntity<String> tooLarge = post("/v1/queries", team, sql(ONE_DAY, true));
        assertThat(tooLarge.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(body(tooLarge).get("code").asText()).isEqualTo("query_too_large");
    }

    @Test
    void requiresAPartitionFilterUnlessItCanAddOne() {
        ResponseEntity<String> refused = post("/v1/queries", team, sql("SELECT MAX(net_amount) FROM retail.sales", true));

        assertThat(refused.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(body(refused).get("code").asText()).isEqualTo("partition_filter_required");
        assertThat(body(refused).at("/check/analysis/findings/0/rule").asText()).isEqualTo("PARTITION_FILTER_MISSING");
    }

    @Test
    void repeatingARequestDoesNotRunItTwice() {
        Map<String, String> key = Map.of("Idempotency-Key", "report-" + UUID.randomUUID());
        JsonNode first = body(call(HttpMethod.POST, "/v1/queries", team, null, sql(ONE_DAY, true), key));
        JsonNode second = body(call(HttpMethod.POST, "/v1/queries", team, null, sql(ONE_DAY, true), key));

        JsonNode other = body(call(HttpMethod.POST, "/v1/queries", team, null, sql(ONE_DAY + " AND store_id = 1", true), key));

        assertThat(second).isEqualTo(first);
        assertThat(other.get("id")).as("another query with the same key").isNotEqualTo(first.get("id"));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM query_runs WHERE team = ?", Long.class, team)).isEqualTo(2);
        assertThat(body(call(HttpMethod.GET, "/v1/queries/" + first.get("id").asText(), team, null, null))).isEqualTo(first);
        assertThat(call(HttpMethod.GET, "/v1/queries/" + first.get("id").asText(), "another-team", null, null)
                .getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    /** A gateway that dies between reserving and starting leaves a run without a job. */
    @Test
    void releasesTheReservationOfAnAbandonedRun() {
        UUID id = UUID.randomUUID();
        String event = """
                {"runId":"%s","startedAt":"%s","user":"ann","team":"%s","outcome":"STARTED","sql":"SELECT 1",
                 "estimatedBytes":1000,"billedBytes":0,"reads":[]}""".formatted(id, Instant.now(), team);
        jdbc.update("INSERT INTO daily_usage (team, day, reserved_bytes) VALUES (?, ?, 1000)", team, LocalDate.now());
        jdbc.update("""
                INSERT INTO query_runs (id, team, username, day, sql, status, estimated_bytes, audit, started_at)
                VALUES (?, ?, 'ann', ?, 'SELECT 1', 'RUNNING', 1000, ?::jsonb, now() - interval '1 minute')""",
                id, team, LocalDate.now(), event);

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(jdbc.queryForObject("SELECT status FROM query_runs WHERE id = ?", String.class, id))
                    .isEqualTo("FAILED");
            assertThat(jdbc.queryForObject("SELECT reserved_bytes FROM daily_usage WHERE team = ?", Long.class, team))
                    .isZero();
        });
        assertThat(body(call(HttpMethod.GET, "/v1/queries/" + id, team, null, null)).get("error").asText())
                .isEqualTo("the query never reached BigQuery");
    }

    @Test
    void advisesOnTheLayoutFromTheQueriesThatRan() {
        for (int i = 0; i < 3; i++) {
            post("/v1/queries", team, sql(Workload.queries().get("17_items_in_store"), true));
        }

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            JsonNode advice = body(call(HttpMethod.GET, "/v1/tables/retail.sales/layout?days=1", team, null, null));
            assertThat(advice.get("queries").asInt()).isGreaterThanOrEqualTo(3);
            assertThat(advice.at("/current/partitionBy").asText()).isEqualTo("sale_date");
        });
    }

    @Test
    void reportsErrorsFromBigQueryAndGivesTheBudgetBack() {
        ResponseEntity<String> failed = post("/v1/queries", team,
                sql("SELECT ERROR('boom') FROM retail.sales WHERE sale_date = '2026-11-27'", true));

        assertThat(failed.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(failed.getBody()).contains("boom");
        assertThat(jdbc.queryForObject("SELECT reserved_bytes FROM daily_usage WHERE team = ?", Long.class, team)).isZero();
    }

    @Test
    void acceptsOnlyValidTokens() {
        assertThat(http.getForEntity("/v1/tables", String.class).getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        HttpHeaders forged = new HttpHeaders();
        forged.setBearerAuth(token(team, "admin", "another-secret-that-is-long-enough-for-hs256"));
        assertThat(http.exchange("/v1/tables", HttpMethod.GET, new HttpEntity<>(forged), String.class).getStatusCode())
                .isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(call(HttpMethod.PUT, "/v1/teams/" + team + "/budget", team, null,
                Map.of("dailyBytes", GB, "perQueryBytes", GB)).getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(http.getForEntity("/actuator/health/readiness", String.class).getStatusCode()).isEqualTo(HttpStatus.OK);
    }

    @Test
    void pricesTheQuery() {
        JsonNode check = body(post("/v1/queries/check", team, sql(ONE_DAY, true)));

        assertThat(check.get("estimatedBytes").asLong()).isEqualTo(10L << 20);
        assertThat(check.get("estimatedCostUsd").asDouble()).isCloseTo(6.25 * (10 << 20) / (1L << 40), within(1e-6));
    }

    private JsonNode direct(String sql) {
        // The same query, sent straight through as written: rewrite=false still records it, so results are comparable.
        JsonNode result = body(post("/v1/queries", team, sql(sql, false)));
        if (result.has("code") && result.get("code").asText().equals("partition_filter_required")) {
            return rowsFromBigQuery(sql);
        }
        assertThat(result.get("status").asText()).as(sql).isEqualTo("SUCCEEDED");
        return result.get("rows");
    }

    /** The gateway refuses some of the originals, so those go to BigQuery without it. */
    private JsonNode rowsFromBigQuery(String sql) {
        try {
            List<List<Object>> rows = new ArrayList<>();
            var result = bigquery.query(QueryJobConfiguration.of(sql));
            for (var row : result.iterateAll()) {
                List<Object> values = new ArrayList<>();
                for (int i = 0; i < row.size(); i++) {
                    values.add(row.get(i).isNull() ? null
                            : switch (result.getSchema().getFields().get(i).getType().getStandardType()) {
                                case INT64 -> row.get(i).getLongValue();
                                case FLOAT64 -> row.get(i).getDoubleValue();
                                case NUMERIC -> row.get(i).getNumericValue();
                                default -> row.get(i).getStringValue();
                            });
                }
                rows.add(values);
            }
            return json.readTree(json.writeValueAsString(rows));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private void setBudget(long daily, long perQuery) {
        assertThat(call(HttpMethod.PUT, "/v1/teams/" + team + "/budget", "platform", "admin",
                Map.of("dailyBytes", daily, "perQueryBytes", perQuery)).getStatusCode()).isEqualTo(HttpStatus.OK);
    }

    private ResponseEntity<String> grant(Instant expiresAt) {
        return call(HttpMethod.POST, "/v1/grants", "governance", "steward", Map.of("team", team, "policyTag", "pii.email",
                "reason", "loyalty report", "expiresAt", expiresAt.toString()));
    }

    private static Map<String, Object> sql(String sql, boolean rewrite) {
        return Map.of("sql", sql, "rewrite", rewrite);
    }

    private ResponseEntity<String> post(String path, String team, Object body) {
        return call(HttpMethod.POST, path, team, null, body);
    }

    private ResponseEntity<String> call(HttpMethod method, String path, String team, String role, Object body) {
        return call(method, path, team, role, body, Map.of());
    }

    private ResponseEntity<String> call(HttpMethod method, String path, String team, String role, Object body,
                                        Map<String, String> extraHeaders) {
        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth(token(team, role, SECRET));
        new HashMap<>(extraHeaders).forEach(headers::set);
        return http.exchange(path, method, new HttpEntity<>(body, headers), String.class);
    }

    private JsonNode body(ResponseEntity<String> response) {
        try {
            return json.readTree(response.getBody());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String token(String team, String role, String secret) {
        JWTClaimsSet claims = new JWTClaimsSet.Builder().subject("ann@example.com").claim("team", team)
                .claim("roles", role == null ? List.of() : List.of(role))
                .expirationTime(Date.from(Instant.now().plusSeconds(600))).build();
        SignedJWT token = new SignedJWT(new JWSHeader(JWSAlgorithm.HS256), claims);
        try {
            token.sign(new MACSigner(secret));
        } catch (JOSEException e) {
            throw new IllegalStateException(e);
        }
        return token.serialize();
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : value;
    }
}
