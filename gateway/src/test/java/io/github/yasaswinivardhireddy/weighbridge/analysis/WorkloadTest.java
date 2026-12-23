package io.github.yasaswinivardhireddy.weighbridge.analysis;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.yasaswinivardhireddy.weighbridge.advisor.LayoutAdvisor;
import io.github.yasaswinivardhireddy.weighbridge.advisor.LayoutAdvisor.PastScan;
import io.github.yasaswinivardhireddy.weighbridge.catalog.TableInfo;
import io.github.yasaswinivardhireddy.weighbridge.support.RetailCatalog;
import io.github.yasaswinivardhireddy.weighbridge.support.Workload;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/** Prices the 20 queries in bench/queries against two years of sales, 10 million lines a day. */
class WorkloadTest {

    private static final Instant NOW = Instant.parse("2026-12-23T10:00:00Z");

    @Test
    void rewritingCutsTheBytesOfTheWorkload() throws Exception {
        SqlAnalyzer analyzer = new SqlAnalyzer(RetailCatalog.create());
        long written = 0;
        long rewritten = 0;
        int improved = 0;
        StringBuilder report = new StringBuilder("| Query | GB as written | GB after rewrite | Partitions read |\n|---|--:|--:|--:|\n");
        // The Spark benchmark runs these as well, to measure on a real engine what is only estimated here.
        Path folder = Files.createDirectories(Path.of("target", "rewritten"));
        for (Map.Entry<String, String> query : Workload.queries().entrySet()) {
            QueryAnalysis analysis = analyzer.analyze(query.getValue(), NOW);
            Files.writeString(folder.resolve(query.getKey() + ".sql"),
                    analysis.rewrittenSql() == null ? query.getValue() : analysis.rewrittenSql());
            QueryAnalysis.Scan sales = analysis.scans().stream()
                    .filter(scan -> scan.table().equals("retail.sales")).findFirst().orElseThrow();
            written += analysis.estimatedBytes();
            rewritten += analysis.rewrittenBytes();
            improved += analysis.rewrittenSql() == null ? 0 : 1;
            report.append(String.format(Locale.ROOT, "| %s | %.1f | %.1f | %d → %d |%n", query.getKey(),
                    analysis.estimatedBytes() / 1e9, analysis.rewrittenBytes() / 1e9, sales.partitionsRead(),
                    sales.partitionsNeeded()));
        }
        report.append(String.format(Locale.ROOT, "| **Total** | **%.0f** | **%.0f** | %d of %d queries rewritten |%n",
                written / 1e9, rewritten / 1e9, improved, Workload.queries().size()));
        report.append(String.format(Locale.ROOT, "%nReduction: %.1f%%%n", 100.0 * (written - rewritten) / written));
        Files.writeString(Path.of("target", "workload.md"), report);

        assertThat(improved).isEqualTo(12);
        assertThat(rewritten).isLessThan(written / 5);
    }

    @Test
    void theAdvisedLayoutBeatsAnUnpartitionedTable() throws Exception {
        TableInfo sales = RetailCatalog.sales();
        TableInfo flat = new TableInfo(sales.dataset(), sales.name(), sales.columns(), sales.rows(), null, List.of(),
                new TreeMap<>(), null);
        SqlAnalyzer analyzer = new SqlAnalyzer(RetailCatalog.create());
        List<PastScan> scans = new ArrayList<>();
        for (String sql : Workload.queries().values()) {
            analyzer.analyze(sql, NOW).scans().stream().filter(scan -> scan.table().equals("retail.sales"))
                    .forEach(scan -> scans.add(new PastScan(scan.columns(), scan.predicates())));
        }

        LayoutAdvisor.Advice advice = new LayoutAdvisor().advise(flat, scans);
        // The Spark benchmark applies this layout to a real table and measures it.
        new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(Path.of("target", "advice.json").toFile(), advice);

        assertThat(advice.advised().partitionBy()).isEqualTo("sale_date");
        assertThat(advice.advised().clusterBy()).startsWith("store_id");
        assertThat(advice.bytesAdvised()).isLessThan(advice.bytesNow() / 4);
    }
}
