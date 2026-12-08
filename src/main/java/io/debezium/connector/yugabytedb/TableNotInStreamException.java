/*
 * Copyright YugabyteDB Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.yugabytedb;

import java.util.Map;
import java.util.Set;

import io.debezium.DebeziumException;

/** Included tables that are not a part of the stream, by UUID so the caller can track each across attempts. */
public class TableNotInStreamException extends DebeziumException {
    private static final long serialVersionUID = 1L;

    private final Set<String> tableIds;

    public TableNotInStreamException(String streamId, Map<String, String> tableNamesById) {
        super(String.format("Each table in %s is in the include list but is not a part of the stream ID %s. "
                + "Remove it from table.include.list, or create a new stream that includes it.",
                tableNamesById.values(), streamId));
        this.tableIds = Set.copyOf(tableNamesById.keySet());
    }

    /** UUIDs of the tables that are not in the stream. A table that is dropped and recreated gets a new one. */
    public Set<String> tableIds() {
        return tableIds;
    }
}
