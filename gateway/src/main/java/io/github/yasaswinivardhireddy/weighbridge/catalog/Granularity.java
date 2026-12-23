package io.github.yasaswinivardhireddy.weighbridge.catalog;

import java.time.LocalDate;

public enum Granularity {
    DAY,
    MONTH,
    YEAR;

    /** First day of the partition that holds the given day. */
    public LocalDate startOf(LocalDate day) {
        return switch (this) {
            case DAY -> day;
            case MONTH -> day.withDayOfMonth(1);
            case YEAR -> day.withDayOfYear(1);
        };
    }

    public LocalDate next(LocalDate start) {
        return switch (this) {
            case DAY -> start.plusDays(1);
            case MONTH -> start.plusMonths(1);
            case YEAR -> start.plusYears(1);
        };
    }
}
