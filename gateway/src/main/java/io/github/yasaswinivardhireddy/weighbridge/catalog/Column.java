package io.github.yasaswinivardhireddy.weighbridge.catalog;

import java.time.LocalDate;

/**
 * A column and the statistics the gateway needs about it.
 *
 * @param averageLength average length in bytes of STRING and BYTES values, 0 for other types
 * @param policyTag     tag that restricts who may read the column, or null
 * @param distinct      approximate number of distinct values, 0 when unknown
 * @param firstDay      earliest day of a temporal column, or null
 * @param lastDay       latest day of a temporal column, or null
 */
public record Column(String name, ColumnType type, double averageLength, String policyTag, long distinct,
                     LocalDate firstDay, LocalDate lastDay) {

    public static Column of(String name, ColumnType type) {
        return new Column(name, type, 0, null, 0, null, null);
    }

    public Column withLength(double averageLength) {
        return new Column(name, type, averageLength, policyTag, distinct, firstDay, lastDay);
    }

    public Column restricted(String policyTag) {
        return new Column(name, type, averageLength, policyTag, distinct, firstDay, lastDay);
    }

    public Column withDistinct(long distinct) {
        return new Column(name, type, averageLength, policyTag, distinct, firstDay, lastDay);
    }

    public Column withDays(LocalDate firstDay, LocalDate lastDay) {
        return new Column(name, type, averageLength, policyTag, distinct, firstDay, lastDay);
    }

    /** Average logical bytes per value, as BigQuery counts them. */
    public double bytesPerValue() {
        return type.fixedBytes() + (type.hasVariableLength() ? averageLength : 0);
    }
}
