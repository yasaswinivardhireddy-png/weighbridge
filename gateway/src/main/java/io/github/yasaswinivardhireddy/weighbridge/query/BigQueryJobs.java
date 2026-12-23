package io.github.yasaswinivardhireddy.weighbridge.query;

import com.google.cloud.NoCredentials;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobId;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatistics.QueryStatistics;
import com.google.cloud.bigquery.JobStatus;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import io.github.yasaswinivardhireddy.weighbridge.common.WeighbridgeProperties;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;

/** Runs jobs in BigQuery. The job id comes from the run id, so starting the same run twice cannot run it twice. */
@Component
class BigQueryJobs {

    /** @param error null when the query succeeded */
    record Finished(long billedBytes, String error, List<String> columns, List<List<Object>> rows, boolean truncated) {
    }

    private final BigQuery client;
    private final WeighbridgeProperties properties;

    BigQueryJobs(BigQuery client, WeighbridgeProperties properties) {
        this.client = client;
        this.properties = properties;
    }

    /** BigQuery's own estimate. It is free and exact, except that it cannot know what clustering will save. */
    long dryRun(String sql) {
        QueryJobConfiguration query =
                QueryJobConfiguration.newBuilder(sql).setDryRun(true).setUseQueryCache(false).build();
        QueryStatistics statistics = client.create(JobInfo.of(query)).getStatistics();
        return statistics.getTotalBytesProcessed();
    }

    /** {@code maximumBytes} makes BigQuery refuse the query, free of charge, if it would read more. */
    void start(UUID runId, String team, String sql, long maximumBytes) {
        QueryJobConfiguration query = QueryJobConfiguration.newBuilder(sql)
                .setMaximumBytesBilled(maximumBytes)
                .setLabels(Map.of("team", label(team), "started_by", "weighbridge"))
                .build();
        try {
            client.create(JobInfo.of(jobId(runId), query));
        } catch (BigQueryException e) {
            if (e.getCode() != 409) { // 409: a previous attempt already started this job.
                throw e;
            }
        }
    }

    boolean exists(UUID runId) {
        return client.getJob(jobId(runId)) != null;
    }

    /** Waits for the job. Empty when it is still running at the end of {@code patience}. */
    Optional<Finished> await(UUID runId, Duration patience) throws InterruptedException {
        long deadline = System.nanoTime() + patience.toNanos();
        long pause = 50;
        while (true) {
            Job job = client.getJob(jobId(runId));
            if (job != null && job.getStatus().getState() == JobStatus.State.DONE) {
                return Optional.of(finished(job));
            }
            if (System.nanoTime() >= deadline) {
                return Optional.empty();
            }
            Thread.sleep(pause);
            pause = Math.min(pause * 2, 1_000);
        }
    }

    private Finished finished(Job job) throws InterruptedException {
        QueryStatistics statistics = job.getStatistics();
        long billed = statistics.getTotalBytesBilled() == null ? 0 : statistics.getTotalBytesBilled();
        if (job.getStatus().getError() != null) {
            return new Finished(billed, job.getStatus().getError().getMessage(), List.of(), List.of(), false);
        }
        TableResult result;
        try {
            result = job.getQueryResults(BigQuery.QueryResultsOption.pageSize(properties.bigquery().maxRows()));
        } catch (BigQueryException e) {
            if (e.isRetryable()) {
                throw e;
            }
            return new Finished(billed, e.getMessage(), List.of(), List.of(), false);
        }
        Schema schema = result.getSchema();
        List<List<Object>> rows = new ArrayList<>();
        for (FieldValueList row : result.getValues()) {
            List<Object> values = new ArrayList<>();
            for (int i = 0; i < row.size(); i++) {
                values.add(value(schema.getFields().get(i), row.get(i)));
            }
            rows.add(values);
        }
        return new Finished(billed, null, schema.getFields().stream().map(Field::getName).toList(), rows,
                result.getTotalRows() > rows.size());
    }

    private static Object value(Field field, FieldValue value) {
        if (value.isNull()) {
            return null;
        }
        if (value.getAttribute() != FieldValue.Attribute.PRIMITIVE) {
            return value.getValue().toString();
        }
        StandardSQLTypeName type = field.getType().getStandardType();
        return switch (type) {
            case INT64 -> value.getLongValue();
            case FLOAT64 -> value.getDoubleValue();
            case BOOL -> value.getBooleanValue();
            case NUMERIC, BIGNUMERIC -> value.getNumericValue();
            case TIMESTAMP -> value.getTimestampInstant().toString();
            default -> value.getStringValue();
        };
    }

    private JobId jobId(UUID runId) {
        JobId.Builder id = JobId.newBuilder().setProject(properties.project()).setJob("weighbridge_" + runId);
        return properties.bigquery().host().isEmpty() ? id.setLocation(properties.bigquery().location()).build()
                : id.build();
    }

    /** Labels show up in the billing export, which is how the cost of each team is reported. */
    private static String label(String team) {
        String label = team.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_-]", "_");
        return label.substring(0, Math.min(63, label.length()));
    }

    @Configuration
    static class Client {

        @Bean
        BigQuery bigQuery(WeighbridgeProperties properties) {
            BigQueryOptions.Builder options = BigQueryOptions.newBuilder().setProjectId(properties.project());
            return properties.bigquery().host().isEmpty()
                    ? options.setLocation(properties.bigquery().location()).build().getService()
                    : options.setHost(properties.bigquery().host()).setCredentials(NoCredentials.getInstance()).build()
                            .getService();
        }
    }
}
