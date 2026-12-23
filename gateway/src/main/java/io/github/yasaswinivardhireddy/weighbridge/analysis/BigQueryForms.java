package io.github.yasaswinivardhireddy.weighbridge.analysis;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlUnknownLiteral;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.util.SqlShuttle;

/** Replaces the few BigQuery forms that Calcite can parse but not plan. The text of the query stays as it is. */
final class BigQueryForms extends SqlShuttle {

    private static final Pattern TIMESTAMP = Pattern.compile(
            "(\\d{4}-\\d{2}-\\d{2})(?:[ T](\\d{2}:\\d{2}(?::\\d{2})?)(\\.\\d+)?)?\\s*(\\S*)");
    private static final Pattern OFFSET = Pattern.compile("([+-])(\\d{1,2})(?::?(\\d{2}))?");
    private static final DateTimeFormatter SECONDS = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    static SqlNode replaceIn(SqlNode query) {
        return query.accept(new BigQueryForms());
    }

    /** {@code EXTRACT(DATE FROM ts)} is another way to write {@code DATE(ts)}. */
    @Override
    public SqlNode visit(SqlCall call) {
        if (call.getKind() == SqlKind.EXTRACT && call.operand(0) instanceof SqlIntervalQualifier unit
                && "DATE".equalsIgnoreCase(unit.timeFrameName)) {
            SqlNode value = call.operand(1);
            return SqlLibraryOperators.DATE.createCall(call.getParserPosition(), value.accept(this));
        }
        return super.visit(call);
    }

    /** BigQuery timestamps may leave out the time and may name a zone. Calcite wants both parts, in UTC. */
    @Override
    public SqlNode visit(SqlLiteral literal) {
        return literal instanceof SqlUnknownLiteral unknown && unknown.tag.equalsIgnoreCase("TIMESTAMP")
                ? SqlLiteral.createUnknown(unknown.tag, inUtc(unknown.getValue()), literal.getParserPosition())
                : literal;
    }

    static String inUtc(String timestamp) {
        Matcher parts = TIMESTAMP.matcher(timestamp.trim());
        if (!parts.matches()) {
            return timestamp;
        }
        try {
            LocalTime time = parts.group(2) == null ? LocalTime.MIDNIGHT : LocalTime.parse(parts.group(2));
            return LocalDate.parse(parts.group(1)).atTime(time).atZone(zone(parts.group(4)))
                    .withZoneSameInstant(ZoneOffset.UTC).format(SECONDS) + (parts.group(3) == null ? "" : parts.group(3));
        } catch (DateTimeException e) {
            return timestamp;
        }
    }

    private static ZoneId zone(String name) {
        Matcher offset = OFFSET.matcher(name);
        if (offset.matches()) {
            int minutes = Integer.parseInt(offset.group(2)) * 60
                    + (offset.group(3) == null ? 0 : Integer.parseInt(offset.group(3)));
            return ZoneOffset.ofTotalSeconds((offset.group(1).equals("-") ? -60 : 60) * minutes);
        }
        return name.isEmpty() ? ZoneOffset.UTC : ZoneId.of(name);
    }
}
