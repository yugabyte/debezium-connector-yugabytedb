package io.debezium.connector.yugabytedb.autoscale;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

public class TableFailuresTest {

    @Test
    public void aTableIsLeftOutAfterThreeFailedSamplesInARow() {
        TableFailures failures = new TableFailures();

        assertFalse(failures.failed("t"));
        assertFalse(failures.failed("t"));
        assertFalse(failures.excluded("t"));
        assertTrue(failures.failed("t"));
        assertTrue(failures.excluded("t"));
        assertFalse(failures.excluded("other"));
    }

    @Test
    public void aSuccessfulSampleStartsTheCountAgain() {
        TableFailures failures = new TableFailures();
        failures.failed("t");
        failures.failed("t");

        failures.succeeded("t");

        assertFalse(failures.failed("t"));
        assertFalse(failures.excluded("t"));
    }

    @Test
    public void aRebuiltTableListGivesLeftOutTablesAnotherChance() {
        TableFailures failures = new TableFailures();
        for (int i = 0; i < TableFailures.EXCLUDE_AFTER; i++) {
            failures.failed("t");
        }

        failures.reset();

        assertFalse(failures.excluded("t"));
        assertFalse(failures.failed("t"));
    }
}
