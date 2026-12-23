package io.github.yasaswinivardhireddy.weighbridge.common;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param restrictedColumns policy tags by column ({@code dataset.table.column}), on top of the ones in BigQuery
 * @param dimensionRows     tables with a date column and at most this many rows are read into memory, so that joins
 *                          with them can be evaluated before a query runs
 * @param reservationLease  how long a query may run before the sweeper checks what became of it
 */
@ConfigurationProperties("weighbridge")
public record WeighbridgeProperties(
        @DefaultValue("demo") String project,
        @DefaultValue("retail") List<String> datasets,
        @DefaultValue Map<String, String> restrictedColumns,
        @DefaultValue("20000") int dimensionRows,
        @DefaultValue("6.25") BigDecimal pricePerTib,
        @DefaultValue("2m") Duration reservationLease,
        @DefaultValue BigQuery bigquery,
        @DefaultValue Audit audit) {

    /**
     * @param host   address of an emulator, or empty for Google Cloud
     * @param dryRun ask BigQuery itself for the estimate; dry runs are free
     */
    public record BigQuery(@DefaultValue("") String host, @DefaultValue("US") String location,
                           @DefaultValue("true") boolean dryRun, @DefaultValue("30s") Duration maxWait,
                           @DefaultValue("1000") int maxRows) {
    }

    public record Audit(@DefaultValue("query-audit") String topic, @DefaultValue("1") int replicas,
                        @DefaultValue("5s") Duration timeout) {
    }
}
