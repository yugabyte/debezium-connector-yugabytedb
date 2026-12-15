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
import io.debezium.connector.yugabytedb.YBClientUtils.TableNotInStreamException;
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

    /** A connector whose {@code stream.membership.timeout.ms} is {@code timeoutMs}. */
    private static YugabyteDBgRPCConnector connectorWithTimeout(RecordingContext recorder, long timeoutMs)
            throws Exception {
        YugabyteDBgRPCConnector connector = connectorWith(recorder);
        Field config = YugabyteDBgRPCConnector.class.getDeclaredField("yugabyteDBConnectorConfig");
        config.setAccessible(true);
        config.set(connector, new YugabyteDBConnectorConfig(Configuration.create()
                .with(RelationalDatabaseConnectorConfig.SERVER_NAME, "unit-test")
                .with(YugabyteDBConnectorConfig.STREAM_ID, UNIT_TEST_STREAM_ID)
                .with(YugabyteDBConnectorConfig.STREAM_MEMBERSHIP_TIMEOUT_MS, timeoutMs)
                .build()));
        return connector;
    }

    private static DebeziumException invokeRaiseErrorAfterTimeout(YugabyteDBgRPCConnector connector,
                                                                  TableNotInStreamException error,
                                                                  boolean raiseOnPermanentError)
            throws Exception {
        Method raiseErrorAfterTimeout = YugabyteDBgRPCConnector.class.getDeclaredMethod(
                "raiseErrorAfterTimeout", TableNotInStreamException.class, boolean.class);
        raiseErrorAfterTimeout.setAccessible(true);
        return (DebeziumException) raiseErrorAfterTimeout.invoke(connector, error, raiseOnPermanentError);
    }

    @Test
    public void membershipErrorShouldOnlyBeReportedOnceTheTimeoutHasPassed() throws Exception {
        RecordingContext recorder = new RecordingContext();
        YugabyteDBgRPCConnector connector = connectorWithTimeout(recorder, 300L);
        TableNotInStreamException notInStream = new TableNotInStreamException("t", "s");

        // The first sighting only starts the timer.
        assertSame(notInStream, invokeRaiseErrorAfterTimeout(connector, notInStream, true));
        assertEquals(0, recorder.raised.size(), "First sighting must not fail the connector.");

        // Still within the timeout: keep retrying.
        assertSame(notInStream, invokeRaiseErrorAfterTimeout(connector, notInStream, true));
        assertEquals(0, recorder.raised.size(), "Within the timeout the connector must keep retrying.");

        Thread.sleep(400L);

        // Past the timeout: now it is permanent.
        assertSame(notInStream, invokeRaiseErrorAfterTimeout(connector, notInStream, true));
        assertEquals(1, recorder.raised.size(), "After the timeout the connector must be marked failed.");
        assertSame(notInStream, recorder.raised.get(0));
    }

    @Test
    public void membershipErrorShouldNeverFailTheConnectorWhenValidating() throws Exception {
        RecordingContext recorder = new RecordingContext();
        // Zero timeout: anything that does raise would do so on the second call.
        YugabyteDBgRPCConnector connector = connectorWithTimeout(recorder, 0L);
        TableNotInStreamException notInStream = new TableNotInStreamException("t", "s");

        for (int i = 0; i < 3; i++) {
            assertSame(notInStream, invokeRaiseErrorAfterTimeout(connector, notInStream, false));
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
