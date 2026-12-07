/*
 * Copyright YugabyteDB Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.yugabytedb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.connector.ConnectorContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.relational.RelationalDatabaseConnectorConfig;

/**
 * Offline unit tests for how {@link YugabyteDBgRPCConnector} reports permanent errors to Kafka
 * Connect. They need no YugabyteDB container.
 * <p>
 * The E2E cases that go through {@code taskConfigs()} against a real cluster are in
 * {@link YugabyteDBCdcFailFastTest}.
 */
public class YugabyteDBgRPCConnectorFailFastTest {

    /**
     * A {@link ConnectorContext} that records what the connector reports instead of failing a worker.
     * A proxy keeps the test independent of the methods the Kafka Connect API version adds to the interface.
     */
    static final class RecordingContext {
        final List<Exception> raised = new ArrayList<>();
        int reconfigurationRequests;

        final ConnectorContext context = (ConnectorContext) Proxy.newProxyInstance(
                ConnectorContext.class.getClassLoader(),
                new Class<?>[]{ ConnectorContext.class },
                (proxy, method, args) -> {
                    if ("raiseError".equals(method.getName())) {
                        raised.add((Exception) args[0]);
                    }
                    else if ("requestTaskReconfiguration".equals(method.getName())) {
                        reconfigurationRequests++;
                    }
                    return null;
                });
    }

    static YugabyteDBgRPCConnector connectorWith(RecordingContext recorder) {
        YugabyteDBgRPCConnector connector = new YugabyteDBgRPCConnector();
        connector.initialize(recorder.context);
        return connector;
    }

    private static Exception invokeRaiseError(YugabyteDBgRPCConnector connector, Exception error) throws Exception {
        Method raiseError = YugabyteDBgRPCConnector.class.getDeclaredMethod("raiseError", Exception.class);
        raiseError.setAccessible(true);
        try {
            return (Exception) raiseError.invoke(connector, error);
        }
        catch (InvocationTargetException e) {
            throw (Exception) e.getCause();
        }
    }

    private static final String UNIT_TEST_STREAM_ID = "unit-test-stream-no-server";

    /**
     * {@link YugabyteDBConnectorConfig}'s constructor asks the server whether the stream is YSQL,
     * and caches the answer per stream ID. Seeding that cache lets these tests build a config
     * without a server.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Boolean> ysqlCache() throws Exception {
        Field cache = YBClientUtils.class.getDeclaredField("isYSQLCache");
        cache.setAccessible(true);
        return (Map<String, Boolean>) cache.get(null);
    }

    @BeforeAll
    public static void seedYsqlCache() throws Exception {
        ysqlCache().put(UNIT_TEST_STREAM_ID, Boolean.TRUE);
    }

    @AfterAll
    public static void clearYsqlCache() throws Exception {
        ysqlCache().remove(UNIT_TEST_STREAM_ID);
    }

    /** A connector whose retry budget is {@code retries × delayMs} milliseconds. */
    private static YugabyteDBgRPCConnector connectorWithBudget(RecordingContext recorder, int retries,
                                                               long delayMs)
            throws Exception {
        YugabyteDBgRPCConnector connector = connectorWith(recorder);
        Field config = YugabyteDBgRPCConnector.class.getDeclaredField("yugabyteDBConnectorConfig");
        config.setAccessible(true);
        config.set(connector, new YugabyteDBConnectorConfig(Configuration.create()
                .with(RelationalDatabaseConnectorConfig.SERVER_NAME, "unit-test")
                .with(YugabyteDBConnectorConfig.STREAM_ID, UNIT_TEST_STREAM_ID)
                .with(YugabyteDBConnectorConfig.MAX_CONNECTOR_RETRIES, retries)
                .with(YugabyteDBConnectorConfig.CONNECTOR_RETRY_DELAY_MS, delayMs)
                .build()));
        return connector;
    }

    private static DebeziumException invokeRetryThenFail(YugabyteDBgRPCConnector connector,
                                                         DebeziumException error,
                                                         boolean raiseOnPermanentError)
            throws Exception {
        Method retryThenFail = YugabyteDBgRPCConnector.class.getDeclaredMethod(
                "retryThenFail", DebeziumException.class, boolean.class);
        retryThenFail.setAccessible(true);
        return (DebeziumException) retryThenFail.invoke(connector, error, raiseOnPermanentError);
    }

    @Test
    public void membershipErrorShouldOnlyBeReportedOnceTheRetryBudgetHasPassed() throws Exception {
        RecordingContext recorder = new RecordingContext();
        // Budget: 1 retry x 1000 ms. Sightings come every 300-500 ms, as Connect's retries would.
        YugabyteDBgRPCConnector connector = connectorWithBudget(recorder, 1, 1000L);
        DebeziumException notInStream = new DebeziumException("The table t is not a part of the stream ID s");

        assertSame(notInStream, invokeRetryThenFail(connector, notInStream, true));
        assertEquals(0, recorder.raised.size(), "First sighting must not fail the connector.");

        // Still within the budget: keep retrying.
        Thread.sleep(300L);
        assertSame(notInStream, invokeRetryThenFail(connector, notInStream, true));
        Thread.sleep(300L);
        assertSame(notInStream, invokeRetryThenFail(connector, notInStream, true));
        assertEquals(0, recorder.raised.size(), "Within the budget the connector must keep retrying.");

        // Past the budget: now it is permanent.
        Thread.sleep(500L);
        assertSame(notInStream, invokeRetryThenFail(connector, notInStream, true));
        assertEquals(1, recorder.raised.size(), "After the budget the connector must be marked failed.");
        assertSame(notInStream, recorder.raised.get(0));
    }

    @Test
    public void membershipErrorAfterAQuietGapShouldStartTheClockAgain() throws Exception {
        RecordingContext recorder = new RecordingContext();
        YugabyteDBgRPCConnector connector = connectorWithBudget(recorder, 1, 1000L);
        DebeziumException tableA = new DebeziumException("The table a is not a part of the stream ID s");
        DebeziumException tableB = new DebeziumException("The table b is not a part of the stream ID s");

        // Table A's join gap starts the clock. A then joins, but no call succeeds to clear it.
        assertSame(tableA, invokeRetryThenFail(connector, tableA, true));
        Thread.sleep(1200L);

        // Table B's join gap, more than the budget later, is a new error: it must not fail at once.
        assertSame(tableB, invokeRetryThenFail(connector, tableB, true));
        assertEquals(0, recorder.raised.size(), "An error after a quiet gap must start the clock again.");
        Thread.sleep(400L);
        assertSame(tableB, invokeRetryThenFail(connector, tableB, true));
        assertEquals(0, recorder.raised.size(), "The new error is still within its own budget.");

        // B keeps failing for the whole budget: now it is permanent.
        Thread.sleep(400L);
        invokeRetryThenFail(connector, tableB, true);
        Thread.sleep(400L);
        assertSame(tableB, invokeRetryThenFail(connector, tableB, true));
        assertEquals(1, recorder.raised.size(), "After its own budget the connector must be marked failed.");
        assertSame(tableB, recorder.raised.get(0));
    }

    @Test
    public void membershipErrorWithZeroBudgetShouldFailOnTheSecondSighting() throws Exception {
        RecordingContext recorder = new RecordingContext();
        // max.connector.retries=0: no wait beyond the first sighting.
        YugabyteDBgRPCConnector connector = connectorWithBudget(recorder, 0, 60000L);
        DebeziumException notInStream = new DebeziumException("The table t is not a part of the stream ID s");

        assertSame(notInStream, invokeRetryThenFail(connector, notInStream, true));
        assertEquals(0, recorder.raised.size(), "First sighting must not fail the connector.");
        Thread.sleep(50L);
        assertSame(notInStream, invokeRetryThenFail(connector, notInStream, true));
        assertEquals(1, recorder.raised.size(), "With no retries the second sighting must fail the connector.");
    }

    @Test
    public void membershipErrorShouldNeverFailTheConnectorWhenValidating() throws Exception {
        RecordingContext recorder = new RecordingContext();
        // Zero budget: anything that does raise would do so immediately on the second call.
        YugabyteDBgRPCConnector connector = connectorWithBudget(recorder, 0, 0L);
        DebeziumException notInStream = new DebeziumException("The table t is not a part of the stream ID s");

        for (int i = 0; i < 3; i++) {
            assertSame(notInStream, invokeRetryThenFail(connector, notInStream, false));
        }

        assertEquals(0, recorder.raised.size(), "validate() must only throw, never mark the connector failed.");
    }

    @Test
    public void raiseErrorShouldReportToConnectContextAndReturnTheSameException() throws Exception {
        RecordingContext recorder = new RecordingContext();
        YugabyteDBgRPCConnector connector = connectorWith(recorder);
        DebeziumException permanent = new DebeziumException("permanent config error");

        Exception returned = invokeRaiseError(connector, permanent);

        assertSame(permanent, returned, "raiseError must return the exception so callers can throw it.");
        assertEquals(1, recorder.raised.size(), "Connect context must be told about the failure exactly once.");
        assertSame(permanent, recorder.raised.get(0));
        assertEquals(0, recorder.reconfigurationRequests, "Failing must not request a task reconfiguration.");
    }
}
