package io.github.yasaswinivardhireddy.weighbridge.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatistics.QueryStatistics;
import com.google.cloud.bigquery.QueryJobConfiguration;
import io.github.yasaswinivardhireddy.weighbridge.common.WeighbridgeProperties;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

/** What the gateway asks of BigQuery on Google Cloud, where the emulator cannot stand in. */
class BigQueryJobsTest {

    private final BigQuery client = mock(BigQuery.class);
    private final BigQueryJobs jobs = new BigQueryJobs(client, new WeighbridgeProperties("shop", List.of("retail"), Map.of(),
            20_000, new BigDecimal("6.25"), Duration.ofMinutes(2),
            new WeighbridgeProperties.BigQuery("", "EU", true, Duration.ofSeconds(30), 1_000),
            new WeighbridgeProperties.Audit("query-audit", 3, Duration.ofSeconds(5))));

    @Test
    void asksForAFreeEstimateThatIgnoresTheCache() {
        QueryStatistics statistics = mock(QueryStatistics.class);
        when(statistics.getTotalBytesProcessed()).thenReturn(123L);
        Job job = mock(Job.class);
        when(job.getStatistics()).thenReturn(statistics);
        when(client.create(any(JobInfo.class))).thenReturn(job);

        assertThat(jobs.dryRun("SELECT 1")).isEqualTo(123);
        assertThat(sentQuery().dryRun()).isTrue();
        assertThat(sentQuery().useQueryCache()).isFalse();
    }

    @Test
    void capsTheBytesAndLabelsTheTeam() {
        UUID run = UUID.randomUUID();

        jobs.start(run, "Price & Promo", "SELECT 1", 42L << 20);

        assertThat(sentQuery().getMaximumBytesBilled()).isEqualTo(42L << 20);
        assertThat(sentQuery().getLabels()).containsEntry("team", "price___promo").containsEntry("started_by", "weighbridge");
        assertThat(sent().getJobId().getJob()).isEqualTo("weighbridge_" + run);
        assertThat(sent().getJobId().getLocation()).isEqualTo("EU");
    }

    @Test
    void startingARunTwiceIsNotAnError() {
        when(client.create(any(JobInfo.class))).thenThrow(new BigQueryException(409, "Already Exists"));
        assertThatCode(() -> jobs.start(UUID.randomUUID(), "t", "SELECT 1", 1)).doesNotThrowAnyException();

        Mockito.reset(client);
        when(client.create(any(JobInfo.class))).thenThrow(new BigQueryException(403, "Quota exceeded"));
        assertThatThrownBy(() -> jobs.start(UUID.randomUUID(), "t", "SELECT 1", 1)).hasMessageContaining("Quota exceeded");
    }

    private JobInfo sent() {
        ArgumentCaptor<JobInfo> captor = ArgumentCaptor.forClass(JobInfo.class);
        Mockito.verify(client).create(captor.capture());
        return captor.getValue();
    }

    private QueryJobConfiguration sentQuery() {
        return sent().getConfiguration();
    }
}
