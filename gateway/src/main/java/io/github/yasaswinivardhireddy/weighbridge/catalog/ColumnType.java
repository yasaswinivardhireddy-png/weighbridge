package io.github.yasaswinivardhireddy.weighbridge.catalog;

/** BigQuery column types with the logical size BigQuery bills for. STRING and BYTES add the length of each value. */
public enum ColumnType {
    BOOL(1),
    INT64(8),
    FLOAT64(8),
    DATE(8),
    DATETIME(8),
    TIME(8),
    TIMESTAMP(8),
    NUMERIC(16),
    BIGNUMERIC(32),
    STRING(2),
    BYTES(2);

    private final int fixedBytes;

    ColumnType(int fixedBytes) {
        this.fixedBytes = fixedBytes;
    }

    public int fixedBytes() {
        return fixedBytes;
    }

    public boolean hasVariableLength() {
        return this == STRING || this == BYTES;
    }

    /** Whether the column can partition a table by day, month or year. */
    public boolean isTemporal() {
        return this == DATE || this == DATETIME || this == TIMESTAMP;
    }
}
