/*
 * Copyright YugabyteDB Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.yugabytedb;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * Tracks how long each included table has been missing from the stream across {@code taskConfigs()}
 * attempts. A new table joins the stream a little after it is created, so a missing table is permanent
 * only once it has stayed missing for a budget.
 */
final class StreamMembershipBudget {
    private final LongSupplier clockMs;
    /** Table UUID to when it was first seen missing. */
    private final Map<String, Long> firstMissingAtMs = new HashMap<>();

    StreamMembershipBudget() {
        this(() -> System.nanoTime() / 1_000_000L);
    }

    StreamMembershipBudget(LongSupplier clockMs) {
        this.clockMs = clockMs;
    }

    /** Forget every table: the check found them all in the stream, or the connector was started again. */
    synchronized void clear() {
        firstMissingAtMs.clear();
    }

    /**
     * The membership check found these tables missing. Returns true once one of them has been missing for
     * {@code budgetMs}, but never on a table's first sighting.
     */
    synchronized boolean tablesMissing(Set<String> tableIds, long budgetMs) {
        long nowMs = clockMs.getAsLong();
        // A table that is no longer reported has joined the stream or was dropped.
        firstMissingAtMs.keySet().retainAll(tableIds);
        // Checked before the new tables are added: a table's first sighting never fails the connector.
        boolean pastBudget = firstMissingAtMs.values().stream().anyMatch(firstMs -> nowMs - firstMs >= budgetMs);
        tableIds.forEach(tableId -> firstMissingAtMs.putIfAbsent(tableId, nowMs));
        return pastBudget;
    }
}
