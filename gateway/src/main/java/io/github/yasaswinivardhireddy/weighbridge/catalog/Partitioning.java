package io.github.yasaswinivardhireddy.weighbridge.catalog;

public record Partitioning(String column, Granularity granularity, boolean filterRequired) {
}
