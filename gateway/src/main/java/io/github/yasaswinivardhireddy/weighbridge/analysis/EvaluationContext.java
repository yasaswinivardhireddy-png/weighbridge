package io.github.yasaswinivardhireddy.weighbridge.analysis;

import java.time.Instant;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;
import org.apache.calcite.DataContext;
import org.apache.calcite.adapter.java.JavaTypeFactory;
import org.apache.calcite.linq4j.QueryProvider;
import org.apache.calcite.schema.SchemaPlus;

/** What Calcite's compiled expressions need at run time: the current row, the clock and BigQuery's default UTC zone. */
final class EvaluationContext implements DataContext {

    /** Days that a condition allows, so that each condition is compiled once per query however often it is needed. */
    final Map<String, DaySet> evaluated = new HashMap<>();

    private final JavaTypeFactory types;
    private final Instant now;
    private Object[] row = {};

    EvaluationContext(JavaTypeFactory types, Instant now) {
        this.types = types;
        this.now = now;
    }

    void row(Object[] values) {
        this.row = values;
    }

    @Override
    public Object get(String name) {
        return switch (name) {
            case "inputRecord" -> row;
            case "utcTimestamp", "currentTimestamp", "localTimestamp" -> now.toEpochMilli();
            case "timeZone" -> TimeZone.getTimeZone("UTC");
            case "locale" -> Locale.ROOT;
            default -> null;
        };
    }

    @Override
    public JavaTypeFactory getTypeFactory() {
        return types;
    }

    @Override
    public SchemaPlus getRootSchema() {
        return null;
    }

    @Override
    public QueryProvider getQueryProvider() {
        return null;
    }
}
