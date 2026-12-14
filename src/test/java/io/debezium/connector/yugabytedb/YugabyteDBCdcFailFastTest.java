package io.debezium.connector.yugabytedb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import com.google.common.net.HostAndPort;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.yb.cdc.CdcService.CDCErrorPB;
import org.yb.client.CDCErrorException;
import org.yb.client.DeleteCDCStreamResponse;
import org.yb.client.YBClient;
import org.yb.client.YBTable;

import ch.qos.logback.classic.Logger;

import org.testcontainers.containers.Container.ExecResult;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.connector.yugabytedb.YBClientUtils.TableNotInStreamException;
import io.debezium.junit.logging.LogInterceptor;
import io.debezium.connector.yugabytedb.common.YugabyteDBContainerTestBase;

/**
 * End-to-end fail-fast tests on a Testcontainers YugabyteDB.
 * Code and message rules are covered by {@link YugabyteDBCdcErrorClassifierTest}.
 * <ul>
 *   <li>{@link #streamExpiredDuringSnapshotShouldFailFast}: an expired stream stops the connector
 *       during the snapshot.</li>
 *   <li>{@link #taskConfigsShouldRaiseErrorWhenStreamIsDeleted},
 *       {@link #taskConfigsShouldRaiseErrorWhenTableIncludeListIsEmpty} and
 *       {@link #taskConfigsShouldRaiseErrorWhenStreamHasNoTables}: permanent errors from
 *       {@code taskConfigs()} mark the connector FAILED;
 *       {@link #validateShouldNotRaiseErrorForPermanentConfigErrors}: config validation does not.</li>
 *   <li>{@link #taskConfigsShouldRaiseErrorOnceTableIsOutOfStreamPastTimeout} and
 *       {@link #taskConfigsShouldClearMembershipTimerOnceEveryTableIsInStream}: an included table
 *       missing from the stream marks the connector FAILED only after
 *       {@code stream.membership.timeout.ms}, counted from the first error after the last check that
 *       found every table.</li>
 *   <li>{@link #streamExpiredForTabletAfterStopShouldFailFast} and
 *       {@link #streamExpiredForTabletDuringConsistentStreamingShouldFailFast}:
 *       an expired tablet stops the connector.</li>
 *   <li>{@link #walGarbageCollectedAfterStopShouldFailFast}: a missing WAL stops the connector.
 *       Which error the server reports depends on whether WAL GC has already trimmed the log
 *       index past the checkpoint: if it has, the server answers {@code CHECKPOINT_TOO_OLD};
 *       if not, it reads the WAL segments and answers {@code UNKNOWN_ERROR}
 *       "is earlier than first_seq_num".</li>
 *   <li>The {@code inject*} tests: transient GetChanges errors are retried.</li>
 * </ul>
 */
public class YugabyteDBCdcFailFastTest extends YugabyteDBContainerTestBase {

    private static final String SIMULATE_GET_CHANGES_ERROR_FLAG = "TEST_cdc_simulate_error_for_get_changes";
    private static final String SKIP_DYNAMIC_TABLE_ADDITION_FLAG = "TEST_cdcsdk_skip_processing_dynamic_table_addition";
    private static final long MEMBERSHIP_TIMEOUT_MS = 3_000L;

    private static final long FAIL_FAST_RETRY_DELAY_MS = 500L;
    private static final long INJECT_RETRY_DELAY_MS = 2_500L;
    /**
     * High RPC attempts and a bounded operation timeout so yb-client exhausts in
     * {@code delayedSendRpcToTablet} with the last {@link CDCErrorException} on the cause chain,
     * not {@code tooManyAttemptsOrTimeout(rpc, null)} from low attempt limits.
     * <p>
     * The timeout has to stay above the GetChanges safe-deadline slack:
     * {@code cdc_read_rpc_timeout_ms} (30s) × {@code cdc_read_safe_deadline_ratio} (0.1) = 3s.
     * A client deadline that short makes GetChanges return {@code safe_hybrid_time = 0}, and
     * explicit checkpointing then keeps polling {@code 1.3} with time 0, so the streaming-ready
     * insert is never delivered.
     */
    private static final long FAIL_FAST_TEST_OPERATION_TIMEOUT_MS = 15_000L;
    private static final long STREAMING_READY_CONSUME_TIMEOUT_MS = 120_000L;
    private static final String STREAMING_READY_LOG = "Beginning to poll the changes from the server";
    private static final String FAIL_FAST_LOG = "Failing fast";
    private static final String CONNECTOR_LOGGER = "io.debezium.connector.yugabytedb";

    private LogInterceptor logs;
    private final AtomicReference<String> completionMessage = new AtomicReference<>();

    @BeforeAll
    public static void beforeClass() throws Exception {
        initializeYBContainer();
        TestHelper.dropAllSchemas();
        resetServerFlags();
    }

    @BeforeEach
    public void before() {
        initializeConnectorTestFramework();
        logs = new LogInterceptor(CONNECTOR_LOGGER);
    }

    @AfterEach
    public void after() throws Exception {
        stopConnector();
        detachLogs();
        TestHelper.executeDDL("drop_tables_and_databases.ddl");
    }

    @AfterAll
    public static void afterClass() throws Exception {
        try {
            resetServerFlags();
        }
        finally {
            shutdownYBContainer();
        }
    }

    /**
     * Calls {@code taskConfigs()} directly (no engine) with a recording {@code ConnectorContext}, so the
     * test sees whether the connector was marked FAILED, not just that it threw.
     */
    @Test
    public void taskConfigsShouldRaiseErrorWhenStreamIsDeleted() throws Exception {
        String table = "t_tc_deleted_stream";
        TestHelper.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name TEXT);");
        String streamId = TestHelper.getNewDbStreamId("yugabyte", table);

        YugabyteDBgRPCConnectorFailFastTest.RecordingContext recorder =
                new YugabyteDBgRPCConnectorFailFastTest.RecordingContext();
        YugabyteDBgRPCConnector connector = YugabyteDBgRPCConnectorFailFastTest.connectorWith(recorder);
        // The stream must exist at start(): building the connector config looks the stream up. It is then
        // deleted before taskConfigs(), as when a stream is dropped while the connector is running.
        connector.start(connectorProps("public." + table, streamId));
        deleteStreamOrFail(streamId);
        try {
            DebeziumException thrown = assertThrows(DebeziumException.class, () -> connector.taskConfigs(1));

            assertEquals(1, recorder.raised.size(),
                    "A deleted stream is permanent: the connector must be marked FAILED exactly once.");
            assertSame(thrown, recorder.raised.get(0));
            assertTrue(thrown.getMessage().startsWith("Failed fetching all tables for the streamid"),
                    thrown.getMessage());
        }
        finally {
            connector.stop();
        }
    }

    @Test
    public void taskConfigsShouldRaiseErrorWhenTableIncludeListIsEmpty() throws Exception {
        String table = "t_tc_empty_include_list";
        TestHelper.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name TEXT);");
        String streamId = TestHelper.getNewDbStreamId("yugabyte", table);

        YugabyteDBgRPCConnectorFailFastTest.RecordingContext recorder =
                new YugabyteDBgRPCConnectorFailFastTest.RecordingContext();
        YugabyteDBgRPCConnector connector = YugabyteDBgRPCConnectorFailFastTest.connectorWith(recorder);
        connector.start(connectorProps("", streamId));
        try {
            DebeziumException thrown = assertThrows(DebeziumException.class, () -> connector.taskConfigs(1));

            assertEquals(1, recorder.raised.size(),
                    "An empty table.include.list is permanent: the connector must be marked FAILED exactly once.");
            assertSame(thrown, recorder.raised.get(0));
            assertTrue(thrown.getMessage().contains("table.include.list is empty"), thrown.getMessage());
        }
        finally {
            connector.stop();
        }
    }

    /**
     * A stream whose tables were removed (on expiry, or with yb-admin as here) has no tables left, and
     * they never rejoin it, so {@code taskConfigs()} must mark the connector FAILED.
     */
    @Test
    public void taskConfigsShouldRaiseErrorWhenStreamHasNoTables() throws Exception {
        TestHelper.dropAllSchemas();
        String table = "t_tc_stream_no_tables";
        TestHelper.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name TEXT);");
        String streamId = TestHelper.getNewDbStreamId("yugabyte", table);

        YugabyteDBgRPCConnectorFailFastTest.RecordingContext recorder =
                new YugabyteDBgRPCConnectorFailFastTest.RecordingContext();
        YugabyteDBgRPCConnector connector = YugabyteDBgRPCConnectorFailFastTest.connectorWith(recorder);
        
        connector.start(connectorProps("public." + table, streamId));
        try {
            try (YBClient ybClient = TestHelper.getYbClient(TestHelper.getMasterAddress())) {
                removeTableFromStream(ybClient, streamId, TestHelper.getYbTable(ybClient, table).getTableId());
                assertTrue(ybClient.getDBStreamInfo(streamId).getTableInfoList().isEmpty(),
                        "The stream should have no tables left after the removal.");
            }

            DebeziumException thrown = assertThrows(DebeziumException.class, () -> connector.taskConfigs(1));

            assertEquals(1, recorder.raised.size(),
                    "A stream with no tables is permanent: the connector must be marked FAILED exactly once.");
            assertSame(thrown, recorder.raised.get(0));
            assertTrue(thrown.getMessage().contains("not associated with any table"), thrown.getMessage());
        }
        finally {
            connector.stop();
        }
    }

    /**
     * An included table removed from the stream never rejoins it. {@code taskConfigs()} keeps throwing,
     * so Connect retries, and marks the connector FAILED once the table has been missing for
     * {@code stream.membership.timeout.ms}.
     */
    @Test
    public void taskConfigsShouldRaiseErrorOnceTableIsOutOfStreamPastTimeout() throws Exception {
        TestHelper.dropAllSchemas();
        String tableInStream = "t_tc_stays_in_stream";
        String tableRemovedFromStream = "t_tc_removed_from_stream";
        TestHelper.execute("CREATE TABLE " + tableInStream + " (id INT PRIMARY KEY, name TEXT);");
        TestHelper.execute("CREATE TABLE " + tableRemovedFromStream + " (id INT PRIMARY KEY, name TEXT);");
        String streamId = TestHelper.getNewDbStreamId("yugabyte", tableInStream);

        YugabyteDBgRPCConnectorFailFastTest.RecordingContext recorder =
                new YugabyteDBgRPCConnectorFailFastTest.RecordingContext();
        YugabyteDBgRPCConnector connector = YugabyteDBgRPCConnectorFailFastTest.connectorWith(recorder);
        connector.start(connectorProps("public." + tableInStream + ",public." + tableRemovedFromStream,
                streamId, MEMBERSHIP_TIMEOUT_MS));
        try {
            try (YBClient ybClient = TestHelper.getYbClient(TestHelper.getMasterAddress())) {
                removeTableFromStream(ybClient, streamId,
                        TestHelper.getYbTable(ybClient, tableRemovedFromStream).getTableId());
            }

            for (int call = 1; call <= 2; call++) {
                TableNotInStreamException thrown =
                        assertThrows(TableNotInStreamException.class, () -> connector.taskConfigs(1));
                assertTrue(thrown.getMessage().contains("public." + tableRemovedFromStream
                        + " is in the include list but is not a part of the stream ID " + streamId), thrown.getMessage());
                assertTrue(recorder.raised.isEmpty(),
                        "Call " + call + " is within the timeout: the connector must not be marked FAILED.");
            }

            Thread.sleep(MEMBERSHIP_TIMEOUT_MS + 500L);

            TableNotInStreamException thrown =
                    assertThrows(TableNotInStreamException.class, () -> connector.taskConfigs(1));
            assertEquals(1, recorder.raised.size(),
                    "Past the timeout the connector must be marked FAILED exactly once.");
            assertSame(thrown, recorder.raised.get(0));
        }
        finally {
            connector.stop();
        }
    }

    /**
     * There is one timer for all tables, so a check that finds every table in the stream must clear it.
     * Otherwise a new table, still joining long after an earlier one joined, would mark a healthy connector
     * FAILED on its first error. A master flag holds new tables out of the stream, so the test decides
     * when they join.
     */
    @Test
    public void taskConfigsShouldClearMembershipTimerOnceEveryTableIsInStream() throws Exception {
        TestHelper.dropAllSchemas();
        String prefix = "t_tc_membership_reset_";
        TestHelper.execute("CREATE TABLE " + prefix + "1 (id INT PRIMARY KEY, name TEXT);");
        String streamId = TestHelper.getNewDbStreamId("yugabyte", prefix + "1");

        YugabyteDBgRPCConnectorFailFastTest.RecordingContext recorder =
                new YugabyteDBgRPCConnectorFailFastTest.RecordingContext();
        YugabyteDBgRPCConnector connector = YugabyteDBgRPCConnectorFailFastTest.connectorWith(recorder);
        connector.start(connectorProps("public." + prefix + ".*", streamId, MEMBERSHIP_TIMEOUT_MS));
        try (YBClient ybClient = TestHelper.getYbClient(TestHelper.getMasterAddress())) {
            // A new table held out of the stream: its first error only starts the timer.
            setMasterFlag(SKIP_DYNAMIC_TABLE_ADDITION_FLAG, "true");
            TestHelper.execute("CREATE TABLE " + prefix + "2 (id INT PRIMARY KEY, name TEXT);");
            assertThrows(TableNotInStreamException.class, () -> connector.taskConfigs(1));
            assertTrue(recorder.raised.isEmpty(), "The first error must not mark the connector FAILED.");

            // Once it joins, a check passes and clears the timer.
            setMasterFlag(SKIP_DYNAMIC_TABLE_ADDITION_FLAG, "false");
            awaitTableInStream(ybClient, streamId, TestHelper.getYbTable(ybClient, prefix + "2").getTableId());
            connector.taskConfigs(1);
            assertTrue(recorder.raised.isEmpty(), "A passing check must not mark the connector FAILED.");

            Thread.sleep(MEMBERSHIP_TIMEOUT_MS + 500L);

            // Another new table held out of the stream: its first error must only start the timer again.
            setMasterFlag(SKIP_DYNAMIC_TABLE_ADDITION_FLAG, "true");
            TestHelper.execute("CREATE TABLE " + prefix + "3 (id INT PRIMARY KEY, name TEXT);");
            assertThrows(TableNotInStreamException.class, () -> connector.taskConfigs(1));
            assertTrue(recorder.raised.isEmpty(),
                    "The passing check must have cleared the timer: a new table's first error must not mark "
                            + "the connector FAILED, but raised: " + recorder.raised);
        }
        finally {
            setMasterFlag(SKIP_DYNAMIC_TABLE_ADDITION_FLAG, "false");
            connector.stop();
        }
    }

    /**
     * Config validation (the REST validate call) runs the same checks but must only report: it must
     * never mark a connector FAILED.
     */
    @Test
    public void validateShouldNotRaiseErrorForPermanentConfigErrors() throws Exception {
        String table = "t_tc_validate_only";
        TestHelper.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name TEXT);");
        String streamId = TestHelper.getNewDbStreamId("yugabyte", table);

        // Building the config looks the stream up and caches the result, so do it while the stream exists.
        new YugabyteDBConnectorConfig(
                failFastConfig("public." + table, streamId).build());
        deleteStreamOrFail(streamId);

        YugabyteDBgRPCConnectorFailFastTest.RecordingContext recorder =
                new YugabyteDBgRPCConnectorFailFastTest.RecordingContext();
        YugabyteDBgRPCConnector connector = YugabyteDBgRPCConnectorFailFastTest.connectorWith(recorder);

        assertThrows(DebeziumException.class,
                () -> connector.validate(connectorProps("public." + table, streamId)));

        assertTrue(recorder.raised.isEmpty(),
                "validate must not mark the connector FAILED, but raised: " + recorder.raised);
    }

    private Map<String, String> connectorProps(String tableInclude, String streamId) throws Exception {
        return connectorProps(tableInclude, streamId, YugabyteDBConnectorConfig.DEFAULT_STREAM_MEMBERSHIP_TIMEOUT_MS);
    }

    private Map<String, String> connectorProps(String tableInclude, String streamId, long membershipTimeoutMs)
            throws Exception {
        // No table monitor thread: nothing here should outlive the test.
        return failFastConfig(tableInclude, streamId)
                .with(YugabyteDBConnectorConfig.AUTO_ADD_NEW_TABLES, false)
                .with(YugabyteDBConnectorConfig.STREAM_MEMBERSHIP_TIMEOUT_MS, membershipTimeoutMs)
                .build()
                .asMap();
    }

    /** Removes the table from the stream with yb-admin, and waits until the master stops listing it. */
    private static void removeTableFromStream(YBClient ybClient, String streamId, String tableId) throws Exception {
        ExecResult removal = ybContainer.execInContainer(
                "/home/yugabyte/bin/yb-admin", "--master_addresses", containerIpAddress + ":7100",
                "remove_user_table_from_change_data_stream", streamId, tableId);
        assertEquals(0, removal.getExitCode(), "yb-admin failed: " + removal.getStdout() + removal.getStderr());

        Awaitility.await()
                .atMost(Duration.ofSeconds(60))
                .pollInterval(Duration.ofMillis(500))
                .until(() -> !YBClientUtils.isTableIncludedInStreamId(ybClient.getDBStreamInfo(streamId), tableId));
    }

    private static void awaitTableInStream(YBClient ybClient, String streamId, String tableId) {
        Awaitility.await()
                .atMost(Duration.ofSeconds(60))
                .pollInterval(Duration.ofMillis(500))
                .until(() -> YBClientUtils.isTableIncludedInStreamId(ybClient.getDBStreamInfo(streamId), tableId));
    }

    private static void setMasterFlag(String name, String value) throws Exception {
        ExecResult result = ybContainer.execInContainer(
                "/home/yugabyte/bin/yb-ts-cli", "--server_address", containerIpAddress + ":7100",
                "set_flag", "--force", name, value);
        assertEquals(0, result.getExitCode(),
                "yb-ts-cli set_flag " + name + " failed: " + result.getStdout() + result.getStderr());
    }

    @Test
    public void streamExpiredForTabletDuringConsistentStreamingShouldFailFast() throws Exception {
        String table = "t_expired_ord";
        TestHelper.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name TEXT);");
        String streamId = TestHelper.getNewDbStreamId("yugabyte", table);


        AtomicReference<Throwable> error = start(failFastConfig("public." + table, streamId)
                .with(YugabyteDBConnectorConfig.TRANSACTION_ORDERING, true)
                .with(YugabyteDBConnectorConfig.OVERRIDE_TRANSACTION_ORDERING_DEPRECATION, true)
                .with("tasks.max", 1));
        waitUntilStreamingReady(error, table, true);
        assertTrue(logs.containsMessage("Transaction ordering enabled: true"),
                "Expected ConsistentStreamingSource path.");
        assertTrue(logs.containsMessage("Processing consistent messages"),
                "Expected consistent streaming loop.");

        applyShortIntentRetentionFlags();
        try {
            stopConnector();
            // Drop the first run's logs. "Processing consistent messages" then shows the
            // restart entered consistent streaming; it does not identify which throwIfFailFast fired.
            resetLogs();
            TestHelper.waitFor(Duration.ofSeconds(8));

            error = start(failFastConfig("public." + table, streamId)
                    .with(YugabyteDBConnectorConfig.TRANSACTION_ORDERING, true)
                    .with(YugabyteDBConnectorConfig.OVERRIDE_TRANSACTION_ORDERING_DEPRECATION, true)
                    .with("tasks.max", 1));
            waitUntilStopped(error, Duration.ofSeconds(60));
            assertFailFastTaskStopped(error.get());
            assertTrue(logsContainExpiredForTablet(),
                    "Expected Stream ID … is expired for Tablet ID ….");
            assertTrue(logs.containsMessage("Processing consistent messages"),
                    "Expected fail-fast on ConsistentStreamingSource path.");
        }
        finally {
            resetIntentRetentionFlags();
        }
    }

    @Test
    public void streamExpiredDuringSnapshotShouldFailFast() throws Exception {
        String table = "t_expired_snapshot";
        TestHelper.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name TEXT);");
        TestHelper.executeBulkWithRange("INSERT INTO " + table + " VALUES (%d, 'snap');", 0, 200);
        String streamId = TestHelper.getNewDbStreamId("yugabyte", table);
        applyShortIntentRetentionFlags();
        try {
            // The snapshot loop waits cdc.poll.interval.active.ms before each GetChanges, so 8 s
            // against 5 s retention makes the first snapshot GetChanges fail with "is expired".
            AtomicReference<Throwable> error = start(failFastConfig("public." + table, streamId)
                    .with(YugabyteDBConnectorConfig.SNAPSHOT_MODE, "initial")
                    .with(YugabyteDBConnectorConfig.LOG_GET_CHANGES, true)
                    .with(YugabyteDBConnectorConfig.CDC_POLL_INTERVAL_ACTIVE_MS, 8_000));
            waitUntilStopped(error, Duration.ofSeconds(90));
            assertFailFastTaskStopped(error.get());
            assertTrue(logs.containsMessage("Requesting snapshot for table " + table));
            assertTrue(logsContainExpiredForTablet());
            assertFalse(logs.containsMessage("Processing messages"));
        }
        finally {
            resetIntentRetentionFlags();
        }
    }

    @Test
    public void streamExpiredForTabletAfterStopShouldFailFast() throws Exception {
        String table = "t_expired_tablet";
        TestHelper.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name TEXT);");
        String streamId = TestHelper.getNewDbStreamId("yugabyte", table);


        AtomicReference<Throwable> error = start(failFastConfig("public." + table, streamId));
        waitUntilStreamingReady(error, table);

        applyShortIntentRetentionFlags();
        try {
            stopConnector();
            // Drop the first run's logs so a retry logged there cannot fail the restart's assertions.
            resetLogs();
            TestHelper.waitFor(Duration.ofSeconds(8));

            error = start(failFastConfig("public." + table, streamId));
            waitUntilStopped(error, Duration.ofSeconds(60));
            assertFailFastTaskStopped(error.get());
            assertTrue(logsContainExpiredForTablet(),
                    "Expected Stream ID … is expired for Tablet ID ….");
        }
        finally {
            resetIntentRetentionFlags();
        }
    }

    @Test
    public void walGarbageCollectedAfterStopShouldFailFast() throws Exception {
        applyWalGcFlags();
        try {
            String table = "t_wal_gc";
            TestHelper.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name TEXT);");
            String streamId = TestHelper.getNewDbStreamId("yugabyte", table);


            AtomicReference<Throwable> error = start(failFastConfig("public." + table, streamId));
            waitUntilStreamingReady(error, table);
            String tabletId;
            try (YBClient ybClient = TestHelper.getYbClient(TestHelper.getMasterAddress())) {
                YBTable ybTable = TestHelper.getYbTable(ybClient, table);
                tabletId = ybClient.getTabletUUIDs(ybTable).iterator().next();
            }
            Set<String> walBeforeStop = listTserverWalSegments(tabletId);
            if (walBeforeStop.isEmpty()) {
                throw new AssertionError("No wal-* segments for tablet " + tabletId);
            }
            stopConnector();

            TestHelper.execute("INSERT INTO " + table
                    + " SELECT g, repeat('x', 4096) FROM generate_series(100, 20100) g;");
            try (YBClient ybClient = TestHelper.getYbClient(TestHelper.getMasterAddress())) {
                YBTable ybTable = TestHelper.getYbTable(ybClient, table);
                ybClient.flushTable(ybTable.getTableId());
            }
            Awaitility.await()
                    .atMost(Duration.ofSeconds(120))
                    .pollInterval(Duration.ofSeconds(1))
                    .until(() -> {
                        Set<String> remaining = new HashSet<>(walBeforeStop);
                        remaining.retainAll(listTserverWalSegments(tabletId));
                        return remaining.isEmpty();
                    });

            // rpc.retry.sleep.time.ms=20_000 with operation.timeout.ms=15_000: the first GetChanges
            // fails with CHECKPOINT_TOO_OLD if WAL GC has already trimmed the log index past the
            // checkpoint, otherwise with UNKNOWN_ERROR "is earlier than first_seq_num". The retry
            // sleep would be 20s, but the 15s deadline expires first, so yb-client gives up with
            // CDCErrorException on the cause chain and throwIfFailFast stops the task.
            // Do not open a YBClient between this start and the assert: AsyncYBClient.sleepTime is
            // static and a new client resets it to 500ms.
            // Drop the first run's logs so a retry logged there cannot fail the restart's assertions.
            resetLogs();
            error = start(failFastConfig("public." + table, streamId)
                    .with(YugabyteDBConnectorConfig.RPC_RETRY_SLEEP_TIME, 20_000));
            waitUntilStopped(error, Duration.ofSeconds(90));
            assertFailFastTaskStopped(error.get());
            assertTrue(logs.containsMessage("code=CHECKPOINT_TOO_OLD")
                    || logs.containsMessage("is earlier than first_seq_num"),
                    "Expected CHECKPOINT_TOO_OLD or 'is earlier than first_seq_num' in Failing fast log.");
        }
        finally {
            resetWalGcFlags();
        }
    }

    /**
     * Removes a table from the stream, waits until the master stops listing it, then calls
     * {@code getTabletListToPollForCDCWithRetry} directly. The connector is not started because
     * {@code taskConfigs()} would reject the missing table before reaching that method.
     */
    @Test
    public void tableRemovedFromStreamShouldFailFastOnTabletList() throws Exception {
        String table = "t_removed_from_stream";
        TestHelper.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name TEXT);");
        String streamId = TestHelper.getNewDbStreamId("yugabyte", table);
        // The config constructor needs a stream ID, nothing else is started.
        YugabyteDBConnectorConfig config = new YugabyteDBConnectorConfig(
                failFastConfig("public." + table, streamId).build());

        // Build the client from the config so it gets the short operation timeout. yb-client keeps
        // retrying TABLE_NOT_FOUND until that timeout, and TestHelper's client uses the 15 min default.
        try (YBClient ybClient = YBClientUtils.getYbClient(config)) {
            YBTable ybTable = TestHelper.getYbTable(ybClient, table);
            String tableId = ybTable.getTableId();

            ExecResult removal = ybContainer.execInContainer(
                    "/home/yugabyte/bin/yb-admin", "--master_addresses", containerIpAddress + ":7100",
                    "remove_user_table_from_change_data_stream", streamId, tableId);
            assertEquals(0, removal.getExitCode(),
                    "yb-admin failed: " + removal.getStdout() + removal.getStderr());

            // The removal is asynchronous: wait until the master stops listing the table.
            Awaitility.await()
                    .atMost(Duration.ofSeconds(60))
                    .pollInterval(Duration.ofMillis(500))
                    .until(() -> !YBClientUtils.isTableIncludedInStreamId(
                            ybClient.getDBStreamInfo(streamId), tableId));

            DebeziumException e = assertThrows(DebeziumException.class,
                    () -> YBClientUtils.getTabletListToPollForCDCWithRetry(
                            ybClient, ybTable, tableId, config));
            assertTrue(e.getMessage().contains("is no longer part of stream"), e.getMessage());
            CDCErrorException cdcError = YugabyteDBCdcErrorClassifier.findCdcError(e.getCause());
            assertNotNull(cdcError, "Cause chain should contain the CDCErrorException from the tserver.");
            assertEquals(CDCErrorPB.Code.TABLE_NOT_FOUND, cdcError.getCDCError().getCode());
        }
    }

    @Test
    public void injectPeerNotStartedShouldRetry() throws Exception {
        assertRetryOnInjectedError("t_inj_peer_not_started", 0);
    }

    @Test
    public void injectTabletUnavailableShouldRetry() throws Exception {
        assertRetryOnInjectedError("t_inj_tablet_unavailable", 1);
    }

    @Test
    public void injectPeerNotReadyToServeShouldRetry() throws Exception {
        assertRetryOnInjectedError("t_inj_leader_not_ready", 3);
    }

    @Test
    public void injectPeerNotLeaderShouldRetry() throws Exception {
        assertRetryOnInjectedError("t_inj_not_leader", 2);
    }

    @Test
    public void injectLogFooterNotFoundShouldRetry() throws Exception {
        assertRetryOnInjectedError("t_inj_log_footer", 4);
    }

    @Test
    public void injectLogReaderNotInitializedShouldRetry() throws Exception {
        assertRetryOnInjectedError("t_inj_log_reader", 5);
    }

    /** Server text uses {@code Tablet}; accept the lowercase form too. */
    private boolean logsContainExpiredForTablet() {
        return logs.containsMessage("is expired for Tablet")
                || logs.containsMessage("is expired for tablet")
                || logs.containsStacktraceElement("is expired for Tablet")
                || logs.containsStacktraceElement("is expired for tablet");
    }

    private static void deleteStreamOrFail(String streamId) throws Exception {
        try (YBClient ybClient = TestHelper.getYbClient(TestHelper.getMasterAddress())) {
            DeleteCDCStreamResponse response =
                    ybClient.deleteCDCStream(Collections.singleton(streamId), false, true);
            if (response.hasError()) {
                throw new AssertionError("deleteCDCStream(" + streamId + ") failed: "
                        + response.errorMessage());
            }
            if (response.getNotFoundStreamIds() != null
                    && response.getNotFoundStreamIds().contains(streamId)) {
                throw new AssertionError("deleteCDCStream did not find " + streamId);
            }
        }
    }

    private void assertFailFastTaskStopped(Throwable error) {
        assertNotNull(error);
        assertTrue(logs.containsMessage(FAIL_FAST_LOG),
                "Expected YugabyteDBCdcErrorClassifier.throwIfFailFast log.");
        assertFalse(logs.containsMessage("will attempt retry"),
                "Should not enter connector retry loop.");
    }

    private void assertRetryOnInjectedError(String table, int simulateCode) throws Exception {
        TestHelper.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name TEXT);");
        String streamId = TestHelper.getNewDbStreamId("yugabyte", table);

        // Same RPC settings as the fail-fast tests: low max.rpc.retry.attempts makes yb-client drop
        // the CDCErrorException, so the classifier would never see the injected error.
        AtomicReference<Throwable> error = start(failFastConfig("public." + table, streamId)
                .with(YugabyteDBConnectorConfig.CONNECTOR_RETRY_DELAY_MS, INJECT_RETRY_DELAY_MS));
        waitUntilStreamingReady(error, table);

        setTserverFlag(SIMULATE_GET_CHANGES_ERROR_FLAG, String.valueOf(simulateCode));
        try {
            Awaitility.await()
                    // yb-client keeps retrying until operation.timeout.ms (15s) before the connector retries.
                    .atMost(Duration.ofSeconds(60))
                    .pollInterval(Duration.ofMillis(200))
                    .until(() -> logs.containsMessage("will attempt retry"));
            assertTrue(logs.containsStacktraceElement("Simulated error"),
                    "Injected error should reach the classifier, not be dropped by yb-client.");
        }
        finally {
            setTserverFlag(SIMULATE_GET_CHANGES_ERROR_FLAG, "-1");
        }
        TestHelper.execute("INSERT INTO " + table + " VALUES (2, 'inject-retry');");

        Awaitility.await()
                .atMost(Duration.ofSeconds(60))
                .pollInterval(Duration.ofMillis(200))
                .until(() -> {
                    if (error.get() != null) {
                        throw new AssertionError("Task failed before inject-retry row.", error.get());
                    }
                    List<SourceRecord> batch = new ArrayList<>();
                    consumeAvailableRecords(batch::add);
                    return batch.stream().anyMatch(record -> ((Struct) record.value())
                            .getStruct("after").getStruct("id").getInt32("value") == 2);
                });

        assertFalse(logs.containsMessage(FAIL_FAST_LOG),
                "Injected code " + simulateCode + " should not fail fast.");
        assertTrue(engine.isRunning(),
                "Injected code " + simulateCode + " should recover after retry.");
        assertNull(error.get(),
                "Task should stay up after injected retryable error.");
    }

    private Configuration.Builder failFastConfig(String tableInclude, String streamId) throws Exception {
        return TestHelper.getConfigBuilder(tableInclude, streamId)
                .with(YugabyteDBConnectorConfig.MAX_CONNECTOR_RETRIES, 2)
                .with(YugabyteDBConnectorConfig.CONNECTOR_RETRY_DELAY_MS, FAIL_FAST_RETRY_DELAY_MS)
                .with(YugabyteDBConnectorConfig.MAX_RPC_RETRY_ATTEMPTS,
                        YugabyteDBConnectorConfig.DEFAULT_MAX_RPC_RETRY_ATTEMPTS)
                .with(YugabyteDBConnectorConfig.OPERATION_TIMEOUT_MS, FAIL_FAST_TEST_OPERATION_TIMEOUT_MS)
                .with(YugabyteDBConnectorConfig.ADMIN_OPERATION_TIMEOUT_MS, FAIL_FAST_TEST_OPERATION_TIMEOUT_MS)
                .with(YugabyteDBConnectorConfig.RPC_RETRY_SLEEP_TIME, 100)
                .with(YugabyteDBConnectorConfig.SNAPSHOT_MODE, "never");
    }

    private AtomicReference<Throwable> start(Configuration.Builder configBuilder) throws Exception {
        AtomicReference<Throwable> completionError = new AtomicReference<>();
        startEngine(configBuilder, (success, message, error) -> {
            completionError.set(error);
            completionMessage.set(message);
            if (!success) {
                LOGGER.info("Connector completed unsuccessfully: {}", message, error);
            }
        });
        return completionError;
    }

    /**
     * Waits until GetChanges is running. Vanilla streaming also waits for one consumed row.
     * Consistent streaming ({@code transaction.ordering}) logs {@code Processing consistent messages}
     * and may not emit a row until a safepoint, so the consumed-row wait is skipped there.
     */
    private void waitUntilStreamingReady(AtomicReference<Throwable> error, String table) throws Exception {
        waitUntilStreamingReady(error, table, false);
    }

    private void waitUntilStreamingReady(
            AtomicReference<Throwable> error, String table, boolean transactionOrdering)
            throws Exception {
        if (error.get() != null) {
            throw new AssertionError("Connector failed before streaming ready.", error.get());
        }
        Awaitility.await()
                .atMost(Duration.ofSeconds(60))
                .pollInterval(Duration.ofMillis(250))
                .until(() -> {
                    if (error.get() != null) {
                        throw new AssertionError("Connector failed before streaming loop.", error.get());
                    }
                    return logs.containsMessage(STREAMING_READY_LOG);
                });
        if (transactionOrdering) {
            return;
        }
        TestHelper.execute("INSERT INTO " + table + " VALUES (1, 'streaming-ready');");
        AtomicLong consumed = new AtomicLong();
        Awaitility.await()
                .atMost(Duration.ofMillis(STREAMING_READY_CONSUME_TIMEOUT_MS))
                .pollInterval(Duration.ofMillis(200))
                .until(() -> {
                    consumed.addAndGet(consumeAvailableRecords(record -> {
                    }));
                    return consumed.get() >= 1;
                });
    }

    private void waitUntilStopped(AtomicReference<Throwable> error, Duration timeout) {
        Awaitility.await()
                .atMost(timeout)
                .pollInterval(Duration.ofMillis(250))
                .until(() -> error.get() != null);
    }

    private void resetLogs() {
        detachLogs();
        logs = new LogInterceptor(CONNECTOR_LOGGER);
    }

    private void detachLogs() {
        if (logs == null) {
            return;
        }
        Logger logger = (Logger) LoggerFactory.getLogger(CONNECTOR_LOGGER);
        logger.detachAppender(logs);
        logs.stop();
        logs = null;
    }

    /** Defaults for every tserver flag this class changes. */
    private static void resetServerFlags() throws Exception {
        setMasterFlag(SKIP_DYNAMIC_TABLE_ADDITION_FLAG, "false");
        setTserverFlag(SIMULATE_GET_CHANGES_ERROR_FLAG, "-1");
        setTserverFlag("cdc_intent_retention_ms", "28800000");
        setTserverFlag("cdcsdk_enable_cleanup_of_expired_table_entries", "true");
        setTserverFlag("enable_log_retention_by_op_idx", "true");
        setTserverFlag("TEST_disable_wal_retention_time", "false");
        setTserverFlag("log_min_segments_to_retain", "2");
        setTserverFlag("retryable_request_timeout_secs", "660");
    }

    private static void setTserverFlag(String name, String value) throws Exception {
        HostAndPort tserver = HostAndPort.fromParts(ybContainer.getHost(), ybContainer.getMappedPort(9100));
        try (YBClient client = TestHelper.getYbClient(TestHelper.getMasterAddress())) {
            if (!client.setFlag(tserver, name, value, true)) {
                throw new RuntimeException("setFlag failed for " + name + " on " + tserver);
            }
        }
    }

    /**
     * Flags must be set before {@code CREATE TABLE} so the tablet is created without a CDC
     * op-index pin or time-based WAL floor. {@code retryable_request_timeout_secs} is shortened
     * so retryable-RPC WAL retention does not keep the old segment.
     */
    private static void applyWalGcFlags() throws Exception {
        setTserverFlag("enable_log_retention_by_op_idx", "false");
        setTserverFlag("TEST_disable_wal_retention_time", "true");
        setTserverFlag("log_min_segments_to_retain", "1");
        setTserverFlag("retryable_request_timeout_secs", "5");
    }

    private static void resetWalGcFlags() throws Exception {
        setTserverFlag("enable_log_retention_by_op_idx", "true");
        setTserverFlag("TEST_disable_wal_retention_time", "false");
        setTserverFlag("log_min_segments_to_retain", "2");
        setTserverFlag("retryable_request_timeout_secs", "660");
    }

    private static Set<String> listTserverWalSegments(String tabletId) throws Exception {
        ExecResult result = ybContainer.execInContainer(
                "sh", "-c",
                "find \"$HOME/var/data\" -name 'wal-*' -path '*tablet-" + tabletId + "*' -type f 2>/dev/null");
        return Arrays.stream(result.getStdout().split("\\R"))
                .map(String::trim)
                .filter(line -> !line.isEmpty())
                .collect(Collectors.toCollection(HashSet::new));
    }

    private static void applyShortIntentRetentionFlags() throws Exception {
        setTserverFlag("cdc_intent_retention_ms", "5000");
        setTserverFlag("cdcsdk_enable_cleanup_of_expired_table_entries", "false");
    }

    /** Server defaults: 8h intent retention, expired-table cleanup enabled. */
    private static void resetIntentRetentionFlags() throws Exception {
        setTserverFlag("cdc_intent_retention_ms", "28800000");
        setTserverFlag("cdcsdk_enable_cleanup_of_expired_table_entries", "true");
    }

}
