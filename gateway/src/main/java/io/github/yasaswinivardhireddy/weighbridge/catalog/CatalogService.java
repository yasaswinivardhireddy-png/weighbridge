package io.github.yasaswinivardhireddy.weighbridge.catalog;

import io.github.yasaswinivardhireddy.weighbridge.analysis.SqlAnalyzer;
import io.github.yasaswinivardhireddy.weighbridge.common.ApiException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Keeps an analyzer for the latest catalog. The gateway is not ready until the first load succeeds. */
@Component("catalog")
public class CatalogService implements HealthIndicator {

    private static final Logger log = LoggerFactory.getLogger(CatalogService.class);

    private final BigQueryCatalogLoader loader;
    private volatile SqlAnalyzer analyzer;

    CatalogService(BigQueryCatalogLoader loader) {
        this.loader = loader;
    }

    @Scheduled(fixedDelayString = "${weighbridge.catalog-refresh:10m}")
    void refreshInBackground() {
        try {
            refresh();
        } catch (RuntimeException e) {
            log.warn("The catalog could not be refreshed, keeping the previous one: {}", e.getMessage());
        }
    }

    public synchronized Catalog refresh() {
        Catalog catalog = loader.load();
        analyzer = new SqlAnalyzer(catalog);
        log.info("Loaded {} tables", catalog.tables().size());
        return catalog;
    }

    public SqlAnalyzer analyzer() {
        SqlAnalyzer current = analyzer;
        if (current == null) {
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "catalog_loading", "The catalog is still loading.");
        }
        return current;
    }

    public TableInfo table(String name) {
        return analyzer().catalog().table(name).orElseThrow(() ->
                new ApiException(HttpStatus.NOT_FOUND, "unknown_table", "There is no table called " + name + "."));
    }

    @Override
    public Health health() {
        return analyzer == null ? Health.outOfService().withDetail("reason", "catalog not loaded").build()
                : Health.up().withDetail("tables", analyzer.catalog().tables().size()).build();
    }
}
