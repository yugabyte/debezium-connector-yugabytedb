/*
 * Copyright YugabyteDB Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.yugabytedb;

import io.debezium.DebeziumException;

/** A table in the include list is not a part of the stream. */
public class TableNotInStreamException extends DebeziumException {
    private static final long serialVersionUID = 1L;

    public TableNotInStreamException(String tableName, String streamId) {
        super(String.format("The table %s is in the include list but is not a part of the stream ID %s. "
                + "Remove it from table.include.list, or create a new stream that includes it.", tableName, streamId));
    }
}
