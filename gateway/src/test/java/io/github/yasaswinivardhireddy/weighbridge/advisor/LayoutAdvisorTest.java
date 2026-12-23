package io.github.yasaswinivardhireddy.weighbridge.advisor;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.yasaswinivardhireddy.weighbridge.advisor.LayoutAdvisor.Advice;
import io.github.yasaswinivardhireddy.weighbridge.advisor.LayoutAdvisor.Layout;
import io.github.yasaswinivardhireddy.weighbridge.advisor.LayoutAdvisor.PastScan;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.ColumnPredicate;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.PredicateKind;
import io.github.yasaswinivardhireddy.weighbridge.catalog.Column;
import io.github.yasaswinivardhireddy.weighbridge.catalog.ColumnType;
import io.github.yasaswinivardhireddy.weighbridge.catalog.Granularity;
import io.github.yasaswinivardhireddy.weighbridge.catalog.TableInfo;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

class LayoutAdvisorTest {

    private static final LocalDate FIRST = LocalDate.of(2025, 1, 1);
    private static final LocalDate LAST = LocalDate.of(2026, 12, 31);
    private static final PastScan ONE_WEEK = new PastScan(List.of("day", "amount"), List.of(
            new ColumnPredicate("day", PredicateKind.RANGE, 7 / 730.0, LAST.minusDays(6), LAST)));
    private static final PastScan ONE_STORE = new PastScan(List.of("store", "amount"), List.of(
            new ColumnPredicate("store", PredicateKind.EQUALITY, 1 / 5_000.0, null, null)));
    private static final PastScan ONE_ITEM = new PastScan(List.of("item", "amount"), List.of(
            new ColumnPredicate("item", PredicateKind.EQUALITY, 1 / 200_000.0, null, null)));
    private static final PastScan STORE_AND_ITEM = new PastScan(List.of("store", "item", "amount"), List.of(
            ONE_STORE.predicates().get(0), ONE_ITEM.predicates().get(0)));

    private final LayoutAdvisor advisor = new LayoutAdvisor();

    private static TableInfo table(long rows) {
        return new TableInfo("retail", "events", List.of(
                Column.of("day", ColumnType.DATE).withDays(FIRST, LAST),
                Column.of("store", ColumnType.INT64).withDistinct(5_000),
                Column.of("item", ColumnType.INT64).withDistinct(200_000),
                Column.of("amount", ColumnType.NUMERIC),
                Column.of("note", ColumnType.STRING).withLength(200)),
                rows, null, List.of(), new TreeMap<>(), null);
    }

    @Test
    void partitionsByTheDateThatQueriesFilterOn() {
        Advice advice = advisor.advise(table(5_000_000_000L), Collections.nCopies(10, ONE_WEEK));

        assertThat(advice.advised()).isEqualTo(new Layout("day", Granularity.DAY, List.of()));
        assertThat((double) advice.bytesAdvised() / advice.bytesNow()).isCloseTo(7 / 730.0, within(0.001));
        assertThat(advice.ddl()).isEqualTo("""
                CREATE TABLE retail.events_v2
                PARTITION BY day
                OPTIONS (require_partition_filter = TRUE)
                AS SELECT * FROM retail.events""");
    }

    @Test
    void usesLargerPartitionsForASmallerTable() {
        Advice advice = advisor.advise(table(50_000_000), Collections.nCopies(10, ONE_WEEK));

        assertThat(advice.advised().granularity()).isEqualTo(Granularity.MONTH);
        assertThat(advice.ddl()).contains("PARTITION BY DATE_TRUNC(day, MONTH)");
    }

    @Test
    void putsTheMostUsefulClusteringColumnFirst() {
        List<PastScan> workload = new ArrayList<>(Collections.nCopies(20, ONE_STORE));
        workload.addAll(Collections.nCopies(2, STORE_AND_ITEM));
        workload.add(ONE_ITEM);

        assertThat(advisor.advise(table(5_000_000_000L), workload).advised().clusterBy()).startsWith("store");

        workload.addAll(Collections.nCopies(60, ONE_ITEM));

        assertThat(advisor.advise(table(5_000_000_000L), workload).advised().clusterBy()).startsWith("item");
    }

    @Test
    void doesNotClusterByAColumnThatIsHardlyEverFiltered() {
        List<PastScan> workload = new ArrayList<>(Collections.nCopies(100, ONE_WEEK));
        workload.add(new PastScan(List.of("day", "amount"), List.of()));

        assertThat(advisor.advise(table(5_000_000_000L), workload).advised().clusterBy()).isEmpty();
    }

    @Test
    void leavesTheTableAloneWithoutAnyQueries() {
        Advice advice = advisor.advise(table(5_000_000_000L), List.of());

        assertThat(advice.ddl()).isNull();
        assertThat(advice.advised()).isEqualTo(advice.current());
    }

    private static org.assertj.core.data.Offset<Double> within(double value) {
        return org.assertj.core.data.Offset.offset(value);
    }
}
