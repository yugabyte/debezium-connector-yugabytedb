/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.yugabytedb.autoscale;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Tables the autoscaler couldn't sample. A table that fails {@link #EXCLUDE_AFTER} samples in a row (dropped, or
 * gone from the stream) is left out until the table list is rebuilt, so the rest of the stream is still sampled.
 */
final class TableFailures {

    static final int EXCLUDE_AFTER = 3;

    private final Map<String, Integer> failures = new HashMap<>();
    private final Set<String> excluded = new HashSet<>();

    boolean excluded(String tableId) {
        return excluded.contains(tableId);
    }

    /** @return whether the table is now left out */
    boolean failed(String tableId) {
        if (failures.merge(tableId, 1, Integer::sum) >= EXCLUDE_AFTER) {
            excluded.add(tableId);
            return true;
        }
        return false;
    }

    void succeeded(String tableId) {
        failures.remove(tableId);
    }

    void reset() {
        failures.clear();
        excluded.clear();
    }
}
