/*
 * Copyright YugabyteDB Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.yugabytedb;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

/** Each test is a timeline of membership checks, in minutes since the previous one. */
public class StreamMembershipBudgetTest {
    private static final long MINUTE_MS = 60_000L;
    private static final long BUDGET_MS = 5 * MINUTE_MS;

    private final AtomicLong nowMs = new AtomicLong();
    private final StreamMembershipBudget budget = new StreamMembershipBudget(nowMs::get);

    /** A check that finds these tables missing. Returns whether the connector must fail. */
    private boolean missingAfter(long minutes, String... tableIds) {
        nowMs.addAndGet(minutes * MINUTE_MS);
        return budget.tablesMissing(Set.of(tableIds), BUDGET_MS);
    }

    @Test
    public void tableMissingForTheWholeBudgetShouldFail() {
        assertFalse(missingAfter(0, "a"), "First sighting must not fail the connector.");
        assertFalse(missingAfter(4, "a"), "4 minutes is within the budget.");

        // Connect backs off between attempts. A gap longer than the budget is still the same missing table.
        assertTrue(missingAfter(6, "a"));
    }

    @Test
    public void firstSightingShouldNotFailEvenWithNoBudget() {
        assertFalse(budget.tablesMissing(Set.of("a"), 0L), "First sighting must not fail the connector.");
        assertTrue(budget.tablesMissing(Set.of("a"), 0L), "With no budget the second sighting must fail it.");
    }

    @Test
    public void tableThatLeftTheMissingListShouldStartFromZero() {
        assertFalse(missingAfter(0, "a"));
        assertFalse(missingAfter(4, "a"));
        // Only b is reported: a has joined the stream.
        assertFalse(missingAfter(1, "b"));

        // a is missing again. Its earlier sightings no longer count.
        assertFalse(missingAfter(1, "a"));
        assertTrue(missingAfter(5, "a"));
    }

    @Test
    public void eachTableShouldHaveItsOwnClock() {
        assertFalse(missingAfter(0, "a"));
        assertFalse(missingAfter(4, "a", "b"), "b's first sighting must not fail the connector.");
        assertTrue(missingAfter(1, "a", "b"), "b showing up must not restart a's 5 minutes.");

        // b was first seen 4 minutes ago, not 8: it does not take over a's time.
        assertFalse(missingAfter(3, "b"));
        assertTrue(missingAfter(1, "b"));
    }

    @Test
    public void clearShouldForgetEveryTable() {
        assertFalse(missingAfter(0, "a"));
        assertFalse(missingAfter(4, "a"));

        // The next check finds every table in the stream.
        budget.clear();

        assertFalse(missingAfter(1, "a"));
        assertFalse(missingAfter(1, "a"), "The 4 minutes before the clear must not count.");
        assertTrue(missingAfter(4, "a"));
    }
}
