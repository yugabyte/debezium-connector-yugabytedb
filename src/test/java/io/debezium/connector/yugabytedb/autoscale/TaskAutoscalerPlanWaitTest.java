package io.debezium.connector.yugabytedb.autoscale;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.junit.jupiter.api.Test;

/** The first plan's wait, which blocks Kafka Connect's herder thread; no autoscaler thread is started. */
public class TaskAutoscalerPlanWaitTest {

    private static TaskAutoscaler autoscaler(String name) {
        TaskAutoscalePolicy.Settings settings = new TaskAutoscalePolicy.Settings(1, 8, 100, 8, 60, 2, 3, 60_000, 60_000, 1.0);
        return new TaskAutoscaler(name, null, null, List.of("table"), settings, 60_000, 10_000);
    }

    @Test
    public void waitsOfConnectorsStartedTogetherOverlap() {
        TaskAutoscaler first = autoscaler("plan-wait-first");
        TaskAutoscaler second = autoscaler("plan-wait-second");

        long start = System.nanoTime();
        assertNull(first.plan(500), "no plan without samples");
        assertNull(second.plan(500));
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        assertTrue(elapsedMs >= 400, "the first waits for its plan: " + elapsedMs + " ms");
        assertTrue(elapsedMs < 900, "the second's wait already ran during the first's: " + elapsedMs + " ms");
    }

    @Test
    public void startsWithoutTablesAsTheConnectorStartsIt() {
        TaskAutoscalePolicy.Settings settings = new TaskAutoscalePolicy.Settings(1, 8, 100, 8, 60, 2, 3, 60_000, 60_000, 1.0);
        // As YugabyteDBgRPCConnector#start does: the tables only arrive with the first taskConfigs.
        TaskAutoscaler autoscaler = new TaskAutoscaler("plan-wait-no-tables", null, null, null, settings, 60_000, 10_000);

        assertFalse(autoscaler.unavailable());
        autoscaler.setTableIds(List.of("table"));
        assertNull(autoscaler.plan(0), "no plan before any sample");
    }

    @Test
    public void onlyTheFirstCallWaits() {
        TaskAutoscaler autoscaler = autoscaler("plan-wait-once");
        autoscaler.plan(0);

        long start = System.nanoTime();
        autoscaler.plan(5_000);

        assertTrue((System.nanoTime() - start) / 1_000_000 < 1_000);
    }
}
