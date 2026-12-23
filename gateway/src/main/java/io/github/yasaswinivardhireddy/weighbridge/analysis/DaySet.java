package io.github.yasaswinivardhireddy.weighbridge.analysis;

import java.time.LocalDate;
import java.util.BitSet;
import java.util.Collection;

/** A set of days within a fixed window, plus whether rows without a date are included. */
record DaySet(LocalDate first, int length, BitSet days, boolean includesNull) {

    static DaySet all(LocalDate first, LocalDate last) {
        int length = (int) (last.toEpochDay() - first.toEpochDay()) + 1;
        BitSet days = new BitSet(length);
        days.set(0, length);
        return new DaySet(first, length, days, true);
    }

    static DaySet none(LocalDate first, LocalDate last) {
        return new DaySet(first, all(first, last).length, new BitSet(), false);
    }

    DaySet union(DaySet other) {
        BitSet result = (BitSet) days.clone();
        result.or(other.days);
        return new DaySet(first, length, result, includesNull || other.includesNull);
    }

    DaySet intersect(DaySet other) {
        BitSet result = (BitSet) days.clone();
        result.and(other.days);
        return new DaySet(first, length, result, includesNull && other.includesNull);
    }

    /** Keeps only the given days. A join never matches a row without a date. */
    DaySet retain(Collection<LocalDate> allowed) {
        BitSet result = new BitSet(length);
        for (LocalDate day : allowed) {
            int index = indexOf(day);
            if (index >= 0 && index < length) {
                result.set(index, days.get(index));
            }
        }
        return new DaySet(first, length, result, false);
    }

    DaySet between(LocalDate from, LocalDate to) {
        BitSet result = (BitSet) days.clone();
        result.clear(0, Math.max(0, indexOf(from)));
        result.clear(Math.min(length, indexOf(to) + 1), length);
        return new DaySet(first, length, result, false);
    }

    boolean anyBetween(LocalDate from, LocalDate toExclusive) {
        int next = days.nextSetBit(Math.max(0, indexOf(from)));
        return next >= 0 && next < indexOf(toExclusive);
    }

    boolean isEverything() {
        return days.cardinality() == length;
    }

    boolean isEmpty() {
        return days.isEmpty();
    }

    int count() {
        return days.cardinality();
    }

    LocalDate firstDay() {
        return first.plusDays(days.nextSetBit(0));
    }

    LocalDate lastDay() {
        return first.plusDays(days.length() - 1L);
    }

    private int indexOf(LocalDate day) {
        return (int) (day.toEpochDay() - first.toEpochDay());
    }
}
