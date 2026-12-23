package io.github.yasaswinivardhireddy.weighbridge.support;

import static io.github.yasaswinivardhireddy.weighbridge.catalog.ColumnType.BOOL;
import static io.github.yasaswinivardhireddy.weighbridge.catalog.ColumnType.DATE;
import static io.github.yasaswinivardhireddy.weighbridge.catalog.ColumnType.INT64;
import static io.github.yasaswinivardhireddy.weighbridge.catalog.ColumnType.NUMERIC;
import static io.github.yasaswinivardhireddy.weighbridge.catalog.ColumnType.STRING;
import static io.github.yasaswinivardhireddy.weighbridge.catalog.ColumnType.TIMESTAMP;

import io.github.yasaswinivardhireddy.weighbridge.catalog.Catalog;
import io.github.yasaswinivardhireddy.weighbridge.catalog.Column;
import io.github.yasaswinivardhireddy.weighbridge.catalog.Granularity;
import io.github.yasaswinivardhireddy.weighbridge.catalog.Partitioning;
import io.github.yasaswinivardhireddy.weighbridge.catalog.TableInfo;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.temporal.TemporalAdjusters;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/** A retail warehouse with two years of sales: 10 million lines a day, partitioned by day. */
public final class RetailCatalog {

    public static final LocalDate FIRST_DAY = LocalDate.of(2025, 1, 1);
    public static final LocalDate LAST_DAY = LocalDate.of(2026, 12, 31);
    public static final long ROWS_PER_DAY = 10_000_000;

    private static final Map<LocalDate, String> HOLIDAYS = Map.of(
            LocalDate.of(2025, 7, 4), "Independence Day", LocalDate.of(2025, 11, 27), "Thanksgiving",
            LocalDate.of(2025, 11, 28), "Black Friday", LocalDate.of(2025, 12, 25), "Christmas",
            LocalDate.of(2026, 7, 4), "Independence Day", LocalDate.of(2026, 11, 26), "Thanksgiving",
            LocalDate.of(2026, 11, 27), "Black Friday", LocalDate.of(2026, 12, 25), "Christmas");

    private RetailCatalog() {
    }

    public static Catalog create() {
        return new Catalog("demo", List.of(sales(), returns(), calendar(),
                table("stores", 5_000, Column.of("store_id", INT64), Column.of("store_name", STRING).withLength(18),
                        Column.of("state", STRING).withLength(2), Column.of("region", STRING).withLength(7)),
                table("items", 200_000, Column.of("item_id", INT64), Column.of("item_name", STRING).withLength(30),
                        Column.of("dept_id", INT64), Column.of("brand", STRING).withLength(12)),
                table("customers", 50_000_000, Column.of("customer_id", INT64),
                        Column.of("full_name", STRING).withLength(16).restricted("pii.name"),
                        Column.of("email", STRING).withLength(24).restricted("pii.email"),
                        Column.of("state", STRING).withLength(2))));
    }

    public static TableInfo sales() {
        NavigableMap<LocalDate, Long> partitions = new TreeMap<>();
        FIRST_DAY.datesUntil(LAST_DAY.plusDays(1)).forEach(day -> partitions.put(day, ROWS_PER_DAY));
        return new TableInfo("retail", "sales", List.of(
                Column.of("sale_id", INT64),
                Column.of("sale_date", DATE).withDays(FIRST_DAY, LAST_DAY).withDistinct(730),
                Column.of("sale_ts", TIMESTAMP).withDays(FIRST_DAY, LAST_DAY),
                Column.of("store_id", INT64).withDistinct(5_000),
                Column.of("item_id", INT64).withDistinct(200_000),
                Column.of("dept_id", INT64).withDistinct(80),
                Column.of("channel", STRING).withLength(6).withDistinct(3),
                Column.of("quantity", INT64),
                Column.of("net_amount", NUMERIC),
                Column.of("loyalty_email", STRING).withLength(24).restricted("pii.email")),
                partitions.size() * ROWS_PER_DAY, new Partitioning("sale_date", Granularity.DAY, true),
                List.of("store_id", "item_id"), partitions, null);
    }

    /** Partitioned by month on a timestamp, to cover the other kind of partitioning. */
    static TableInfo returns() {
        NavigableMap<LocalDate, Long> partitions = new TreeMap<>();
        for (LocalDate month = FIRST_DAY; !month.isAfter(LAST_DAY); month = month.plusMonths(1)) {
            partitions.put(month, 5_000_000L);
        }
        return new TableInfo("retail", "returns", List.of(
                Column.of("sale_id", INT64),
                Column.of("returned_at", TIMESTAMP).withDays(FIRST_DAY, LAST_DAY),
                Column.of("reason", STRING).withLength(10).withDistinct(12),
                Column.of("refund", NUMERIC)),
                partitions.size() * 5_000_000L, new Partitioning("returned_at", Granularity.MONTH, false),
                List.of(), partitions, null);
    }

    static TableInfo calendar() {
        List<Object[]> rows = new ArrayList<>();
        FIRST_DAY.datesUntil(LAST_DAY.plusDays(1)).forEach(day -> {
            int year = day.isBefore(fiscalYearStart(day.getYear())) ? day.getYear() - 1 : day.getYear();
            long week = (day.toEpochDay() - fiscalYearStart(year).toEpochDay()) / 7 + 1;
            rows.add(new Object[] {day, (long) year, week, HOLIDAYS.get(day), HOLIDAYS.containsKey(day)});
        });
        return new TableInfo("retail", "calendar", List.of(
                Column.of("date", DATE), Column.of("fiscal_year", INT64), Column.of("fiscal_week", INT64),
                Column.of("holiday", STRING).withLength(12), Column.of("is_holiday", BOOL)),
                rows.size(), null, List.of(), new TreeMap<>(), rows);
    }

    /** Fiscal weeks run from Saturday to Friday, and the year starts on the Saturday closest to 1 February. */
    public static LocalDate fiscalYearStart(int year) {
        return LocalDate.of(year, 1, 29).with(TemporalAdjusters.nextOrSame(DayOfWeek.SATURDAY));
    }

    private static TableInfo table(String name, long rows, Column... columns) {
        return new TableInfo("retail", name, List.of(columns), rows, null, List.of(), new TreeMap<>(), null);
    }
}
