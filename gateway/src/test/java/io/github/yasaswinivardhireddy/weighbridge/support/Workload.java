package io.github.yasaswinivardhireddy.weighbridge.support;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/** The files in {@code bench/}, shared by the Java tests and the Spark benchmark. */
public final class Workload {

    private static final Path BENCH = Path.of("..", "bench");

    private Workload() {
    }

    public static Map<String, String> queries() {
        try (Stream<Path> files = Files.list(BENCH.resolve("queries"))) {
            Map<String, String> queries = new TreeMap<>();
            for (Path file : files.filter(path -> path.toString().endsWith(".sql")).toList()) {
                queries.put(file.getFileName().toString().replace(".sql", ""), Files.readString(file).strip());
            }
            return queries;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** The statements that create the retail tables. */
    public static List<String> tables(int linesPerDay) {
        try {
            String script = Files.readString(BENCH.resolve("retail.sql"))
                    .replace("{lines_per_day}", Integer.toString(linesPerDay));
            return Stream.of(script.split(";\\s*\\n")).map(String::strip).filter(statement -> !statement.isEmpty()).toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
