package io.github.yasaswinivardhireddy.weighbridge.analysis;

import static io.github.yasaswinivardhireddy.weighbridge.support.RetailCatalog.ROWS_PER_DAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.ColumnPredicate;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.Finding;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.RestrictedColumn;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.Rule;
import io.github.yasaswinivardhireddy.weighbridge.analysis.QueryAnalysis.Scan;
import io.github.yasaswinivardhireddy.weighbridge.support.RetailCatalog;
import java.time.Instant;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class SqlAnalyzerTest {

    private static final Instant NOW = Instant.parse("2026-12-23T10:00:00Z");
    private static final int ALL_DAYS = 730;
    private static final SqlAnalyzer ANALYZER = new SqlAnalyzer(RetailCatalog.create());

    /** Analyzes a query, and checks that the rewrite costs what was promised and cannot be improved again. */
    private static QueryAnalysis analyze(String sql) {
        QueryAnalysis analysis = ANALYZER.analyze(sql, NOW);
        if (analysis.rewrittenSql() != null) {
            QueryAnalysis again = ANALYZER.analyze(analysis.rewrittenSql(), NOW);
            assertThat(again.estimatedBytes()).as("cost of the rewritten query").isEqualTo(analysis.rewrittenBytes());
            assertThat(again.rewrittenSql()).as("second rewrite").isNull();
        }
        return analysis;
    }

    private static Scan sales(QueryAnalysis analysis) {
        return analysis.scans().stream().filter(scan -> scan.table().equals("retail.sales")).findFirst().orElseThrow();
    }

    @Nested
    class Estimates {

        @Test
        void billsOnlyTheColumnsAndPartitionsTheQueryNeeds() {
            QueryAnalysis analysis = analyze("""
                    SELECT store_id, SUM(net_amount) AS revenue
                    FROM retail.sales
                    WHERE sale_date BETWEEN DATE '2026-11-21' AND DATE '2026-11-27'
                    GROUP BY store_id
                    ORDER BY revenue DESC
                    LIMIT 10""");

            assertThat(sales(analysis).columns()).containsExactly("sale_date", "store_id", "net_amount");
            assertThat(sales(analysis).partitionsRead()).isEqualTo(7);
            assertThat(analysis.estimatedBytes()).isEqualTo(7 * ROWS_PER_DAY * (8 + 8 + 16));
            assertThat(analysis.rewrittenSql()).isNull();
            assertThat(analysis.findings()).isEmpty();
        }

        @Test
        void countsTheLengthOfStrings() {
            QueryAnalysis analysis =
                    analyze("SELECT COUNT(DISTINCT channel) FROM retail.sales WHERE sale_date = '2026-11-27'");

            assertThat(analysis.estimatedBytes()).isEqualTo(ROWS_PER_DAY * (8 + 2 + 6));
        }

        @Test
        void ignoresColumnsThatASubqueryReturnsButNobodyUses() {
            QueryAnalysis analysis =
                    analyze("SELECT store_id FROM (SELECT * FROM retail.sales) WHERE sale_date = '2026-11-27'");

            assertThat(sales(analysis).columns()).containsExactly("sale_date", "store_id");
        }

        @Test
        void billsAtLeastTenMegabytesPerTable() {
            assertThat(analyze("SELECT state FROM retail.stores").estimatedBytes()).isEqualTo(10 * 1024 * 1024);
        }

        @Test
        void readsNothingWhenTheDateIsOutsideTheTable() {
            assertThat(analyze("SELECT COUNT(*) FROM retail.sales WHERE sale_date = '2030-01-01'").estimatedBytes())
                    .isZero();
        }
    }

    @Nested
    class PartitionPruning {

        @ParameterizedTest(name = "{1} partitions: {0}")
        @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
                sale_date = '2026-11-27'                                            | 1
                sale_date IN ('2026-11-26', '2026-11-27', '2026-12-25')             | 3
                sale_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 6 DAY)               | 15
                sale_date BETWEEN '2026-12-01' AND CURRENT_DATE()                   | 23
                DATE_TRUNC(sale_date, MONTH) = '2026-11-01'                         | 30
                EXTRACT(YEAR FROM sale_date) = 2026                                 | 365
                DATE_ADD(sale_date, INTERVAL 1 DAY) = '2026-11-27'                  | 1
                DATE_DIFF(DATE '2026-12-23', sale_date, DAY) BETWEEN 0 AND 6        | 7
                sale_date = '2026-11-26' AND store_id = 1 OR sale_date = '2026-11-27' AND store_id = 2 | 2
                sale_date = '2026-11-27' OR store_id = 7                            | 730
                sale_date > '2026-12-24' AND MOD(store_id, 2) = 0                   | 7
                """)
        void followsTheFormsBigQueryDocuments(String condition, int partitions) {
            QueryAnalysis analysis = analyze("SELECT SUM(quantity) FROM retail.sales WHERE " + condition);

            assertThat(sales(analysis).partitionsRead()).isEqualTo(partitions);
            assertThat(analysis.rewrittenSql()).isNull();
        }

        @ParameterizedTest(name = "{1} months: {0}")
        @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
                returned_at >= TIMESTAMP '2026-11-15 00:00:00+00'                       | 2
                DATE(returned_at) = '2026-11-27'                                        | 1
                CAST(returned_at AS DATE) BETWEEN '2026-10-31' AND '2026-11-01'         | 2
                EXTRACT(DATE FROM returned_at) = '2026-11-27'                           | 1
                TIMESTAMP_TRUNC(returned_at, MONTH) = TIMESTAMP '2026-11-01 00:00:00+00' | 1
                FORMAT_TIMESTAMP('%F', returned_at) = '2026-11-27'                      | 1
                returned_at = TIMESTAMP '2026-11-27 10:30:00+00'                        | 1
                """)
        void handlesTimestampsPartitionedByMonth(String condition, int partitions) {
            QueryAnalysis analysis = analyze("SELECT SUM(refund) FROM retail.returns WHERE " + condition);

            assertThat(analysis.scans().get(0).partitionsRead()).isEqualTo(partitions);
        }

        @Test
        void neverPrunesOnAConditionItCannotEvaluate() {
            QueryAnalysis analysis = analyze("SELECT COUNT(*) FROM retail.sales WHERE is_open_day(sale_date) = TRUE");

            assertThat(sales(analysis).partitionsRead()).isEqualTo(ALL_DAYS);
            assertThat(analysis.rewrittenSql()).isNull();
        }
    }

    @Nested
    class Rewrites {

        @Test
        void turnsAFiscalWeekFromTheCalendarIntoADateRange() {
            QueryAnalysis analysis = analyze("""
                    SELECT s.store_id, SUM(s.net_amount) AS revenue
                    FROM retail.sales AS s
                    JOIN retail.calendar AS c ON s.sale_date = c.date
                    WHERE c.fiscal_year = 2026 AND c.fiscal_week = 43
                    GROUP BY 1""");

            assertThat(sales(analysis).partitionsRead()).isEqualTo(ALL_DAYS);
            assertThat(sales(analysis).partitionsNeeded()).isEqualTo(7);
            assertThat(analysis.findings()).extracting(Finding::rule).containsExactly(Rule.PARTITION_FILTER_IN_JOIN);
            assertThat(analysis.rewrittenSql()).isEqualTo("""
                    SELECT s.store_id, SUM(s.net_amount) AS revenue
                    FROM (SELECT sale_date, store_id, net_amount FROM retail.sales \
                    WHERE sale_date BETWEEN DATE '2026-11-21' AND DATE '2026-11-27') AS s
                    JOIN retail.calendar AS c ON s.sale_date = c.`date`
                    WHERE c.fiscal_year = 2026 AND c.fiscal_week = 43
                    GROUP BY 1""");
        }

        @Test
        void listsTheDaysWhenTheyAreFarApart() {
            QueryAnalysis analysis = analyze("""
                    SELECT COUNT(*) FROM retail.sales
                    WHERE sale_date IN (SELECT date FROM retail.calendar WHERE holiday = 'Black Friday')""");

            assertThat(sales(analysis).partitionsNeeded()).isEqualTo(2);
            assertThat(analysis.rewrittenSql())
                    .contains("WHERE sale_date IN (DATE '2025-11-28', DATE '2026-11-27')) AS sales");
        }

        @ParameterizedTest(name = "{1} partitions: {0}")
        @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
                FORMAT_DATE('%Y-%m', sale_date) = '2026-11'                                | 30
                EXTRACT(YEAR FROM sale_date) = 2026 AND EXTRACT(MONTH FROM sale_date) = 11 | 30
                CAST(sale_date AS STRING) = '2026-11-27'                                   | 1
                LAST_DAY(sale_date) = '2026-02-28'                                         | 28
                """)
        void replacesFunctionsThatPreventPruning(String condition, int partitions) {
            QueryAnalysis analysis = analyze("SELECT SUM(quantity) FROM retail.sales WHERE " + condition);

            assertThat(sales(analysis).partitionsRead()).isGreaterThan(partitions);
            assertThat(sales(analysis).partitionsNeeded()).isEqualTo(partitions);
            assertThat(analysis.findings()).extracting(Finding::rule).containsExactly(Rule.PARTITION_FILTER_IGNORED);
        }

        @Test
        void evaluatesASubqueryOnTheCalendar() {
            QueryAnalysis analysis = analyze("""
                    SELECT SUM(quantity) FROM retail.sales
                    WHERE sale_date = (SELECT MAX(date) FROM retail.calendar WHERE is_holiday AND fiscal_year = 2026)""");

            assertThat(sales(analysis).partitionsNeeded()).isEqualTo(1);
            assertThat(analysis.rewrittenSql()).contains("DATE '2026-12-25' AND DATE '2026-12-25'");
        }

        @Test
        void rewritesOnlyTheReferenceThatNeedsIt() {
            QueryAnalysis analysis = analyze("""
                    WITH this_year AS (
                      SELECT store_id, SUM(net_amount) AS revenue
                      FROM retail.sales JOIN retail.calendar ON sale_date = date
                      WHERE fiscal_year = 2026 AND fiscal_week = 43
                      GROUP BY store_id
                    ), last_year AS (
                      SELECT store_id, SUM(net_amount) AS revenue
                      FROM retail.sales
                      WHERE sale_date BETWEEN '2025-11-22' AND '2025-11-28'
                      GROUP BY store_id
                    )
                    SELECT store_id, SAFE_DIVIDE(t.revenue, l.revenue) - 1 AS growth
                    FROM this_year t JOIN last_year l USING (store_id)""");

            assertThat(analysis.scans()).filteredOn(scan -> scan.table().equals("retail.sales"))
                    .extracting(Scan::partitionsNeeded).containsExactly(7, 7);
            assertThat(analysis.rewrittenSql()).containsOnlyOnce("(SELECT sale_date, store_id, net_amount FROM");
        }

        @ParameterizedTest
        @ValueSource(strings = {
            // The calendar does not limit the rows of an outer join.
            """
            SELECT COUNT(*) FROM retail.sales s
            LEFT JOIN retail.calendar c ON s.sale_date = c.date AND c.is_holiday""",
            // Filtering before LIMIT would return other rows.
            """
            SELECT COUNT(*) FROM (SELECT * FROM retail.sales ORDER BY net_amount DESC LIMIT 100) s
            JOIN retail.calendar c ON s.sale_date = c.date WHERE c.is_holiday""",
            // Filtering before ROW_NUMBER would change the numbering.
            """
            SELECT store_id FROM (
              SELECT *, ROW_NUMBER() OVER (PARTITION BY store_id ORDER BY sale_ts DESC) AS latest FROM retail.sales) s
            JOIN retail.calendar c ON s.sale_date = c.date WHERE c.is_holiday AND latest = 1""",
            // Rows without a date also match.
            "SELECT COUNT(*) FROM retail.sales WHERE FORMAT_DATE('%Y', sale_date) = '2026' OR sale_date IS NULL"})
        void leavesQueriesAloneWhenAFilterCouldChangeTheResult(String sql) {
            assertThat(analyze(sql).rewrittenSql()).isNull();
        }
    }

    @Nested
    class Access {

        @Test
        void reportsRestrictedColumnsEvenWhenTheirValuesAreDropped() {
            QueryAnalysis analysis =
                    analyze("SELECT store_id FROM (SELECT * FROM retail.sales) WHERE sale_date = '2026-11-27'");

            assertThat(sales(analysis).restrictedColumns())
                    .containsExactly(new RestrictedColumn("retail.sales.loyalty_email", "pii.email"));
            assertThat(analysis.findings()).extracting(Finding::rule).containsExactly(Rule.SELECT_STAR);
        }

        @ParameterizedTest
        @ValueSource(strings = {
            "SELECT dept_id FROM retail.sales WHERE sale_date = (SELECT MAX(date) FROM retail.calendar WHERE is_holiday)",
            "SELECT dept_id FROM retail.sales WHERE sale_date IN (SELECT date FROM retail.calendar WHERE is_holiday)",
            "SELECT dept_id FROM retail.sales WHERE sale_date = '2026-11-27' AND EXISTS "
                    + "(SELECT 1 FROM retail.stores t WHERE t.store_id = sales.store_id AND t.state = 'TX')"})
        void ignoresRestrictedColumnsThatAreNotMentioned(String sql) {
            assertThat(sales(analyze(sql)).restrictedColumns()).isEmpty();
        }

        @Test
        void acceptsSelectStarExceptTheRestrictedColumn() {
            assertThat(sales(analyze("SELECT * EXCEPT (loyalty_email) FROM retail.sales WHERE sale_date = '2026-11-27'"))
                    .restrictedColumns()).isEmpty();
        }

        @ParameterizedTest
        @ValueSource(strings = {
            "SELECT COUNT(*) FROM retail.sales WHERE sale_date = '2026-11-27' AND loyalty_email LIKE 'a%'",
            "SELECT TO_HEX(SHA256(loyalty_email)) FROM retail.sales WHERE sale_date = '2026-11-27'",
            "SELECT store_id FROM retail.sales WHERE sale_date = '2026-11-27' ORDER BY loyalty_email",
            "SELECT store_id FROM retail.sales WHERE sale_date = '2026-11-27' AND EXISTS "
                    + "(SELECT 1 FROM retail.stores t WHERE t.store_id = sales.store_id AND loyalty_email IS NOT NULL)"})
        void findsRestrictedColumnsAnywhereInTheQuery(String sql) {
            assertThat(sales(analyze(sql)).restrictedColumns()).extracting(RestrictedColumn::policyTag)
                    .containsExactly("pii.email");
        }
    }

    @Nested
    class Syntax {

        @ParameterizedTest
        @ValueSource(strings = {
            "SELECT store_id FROM `demo.retail.sales` WHERE sale_date = '2026-11-27'",
            "SELECT store_id FROM demo.retail.sales WHERE sale_date = '2026-11-27'",
            "SELECT store_id FROM `demo`.`retail`.`sales` s WHERE s.sale_date = '2026-11-27'",
            "SELECT store_id, item_id FROM retail.sales WHERE sale_date = '2026-11-27' "
                    + "QUALIFY ROW_NUMBER() OVER (PARTITION BY store_id ORDER BY net_amount DESC) = 1",
            "SELECT COUNTIF(quantity > 1), APPROX_COUNT_DISTINCT(item_id), ANY_VALUE(channel) FROM retail.sales "
                    + "WHERE sale_date = '2026-11-27'",
            "SELECT CAST(store_id AS STRING), IF(quantity > 1, 'many', 'one'), IFNULL(channel, 'none') "
                    + "FROM retail.sales WHERE sale_date = '2026-11-27'",
            "SELECT dept_id, STRING_AGG(DISTINCT channel, ', ') FROM retail.sales WHERE sale_date = '2026-11-27' "
                    + "GROUP BY dept_id HAVING COUNT(*) > 100"})
        void readsBigQuerySyntax(String sql) {
            assertThat(sales(analyze(sql)).partitionsRead()).isEqualTo(1);
        }

        @Test
        void explainsWhatIsWrong() {
            assertThatThrownBy(() -> analyze("SELECT price FROM retail.sales"))
                    .isInstanceOf(InvalidQueryException.class).hasMessageContaining("'price' not found");
            assertThatThrownBy(() -> analyze("SELECT 1 FROM retail.refunds"))
                    .isInstanceOf(InvalidQueryException.class).hasMessageContaining("'refunds' not found");
            assertThatThrownBy(() -> analyze("SELECT FROM WHERE")).isInstanceOf(InvalidQueryException.class);
            assertThatThrownBy(() -> analyze("DELETE FROM retail.sales WHERE TRUE"))
                    .isInstanceOf(InvalidQueryException.class).hasMessageContaining("Only SELECT");
        }
    }

    @Test
    void describesConditionsForTheLayoutAdvisor() {
        Scan scan = sales(analyze("SELECT SUM(quantity) FROM retail.sales "
                + "WHERE sale_date BETWEEN '2026-11-01' AND '2026-11-30' AND store_id IN (1, 2, 3) AND quantity > 5"));

        assertThat(scan.predicates()).extracting(p -> p.column() + " " + p.kind())
                .containsExactlyInAnyOrder("sale_date RANGE", "store_id EQUALITY", "quantity RANGE");
        assertThat(scan.predicates()).filteredOn(p -> p.column().equals("store_id"))
                .extracting(ColumnPredicate::selectivity).containsExactly(3.0 / 5_000);
    }
}
