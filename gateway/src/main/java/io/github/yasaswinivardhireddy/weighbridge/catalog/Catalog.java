package io.github.yasaswinivardhireddy.weighbridge.catalog;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/** An immutable snapshot of the tables the gateway knows about. */
public final class Catalog {

    private final String project;
    private final Map<String, TableInfo> tables = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

    public Catalog(String project, Collection<TableInfo> tables) {
        this.project = project;
        tables.forEach(table -> this.tables.put(table.qualifiedName(), table));
    }

    public String project() {
        return project;
    }

    public List<TableInfo> tables() {
        return List.copyOf(tables.values());
    }

    /** Finds a table by {@code dataset.table} or {@code project.dataset.table}. */
    public Optional<TableInfo> table(String name) {
        String prefix = project + ".";
        String local = name.regionMatches(true, 0, prefix, 0, prefix.length()) ? name.substring(prefix.length()) : name;
        return Optional.ofNullable(tables.get(local));
    }
}
