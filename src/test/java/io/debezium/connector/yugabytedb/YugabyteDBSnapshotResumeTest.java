package io.debezium.connector.yugabytedb;

import io.debezium.config.Configuration;
import io.debezium.connector.yugabytedb.common.YugabyteDBContainerTestBase;
import io.debezium.connector.yugabytedb.common.YugabytedTestBase;
import io.debezium.connector.yugabytedb.connection.OpId;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.yb.client.CdcSdkCheckpoint;
import org.yb.client.GetCheckpointResponse;
import org.yb.client.YBClient;
import org.yb.client.YBTable;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Basic unit tests to ensure proper working of snapshot resuming functionality - the connector
 * will resume the snapshot from the snapshot key returned. For more reference see
 * {@linkplain YugabyteDBSnapshotChangeEventSource#doExecute}
 *
 * @author Vaibhav Kushwaha (vkushwaha@yugabyte.com)
 */
public class YugabyteDBSnapshotResumeTest extends YugabyteDBContainerTestBase {
	private final String insertStmtFormat = "INSERT INTO t1 VALUES (%d, 'Vaibhav', 'Kushwaha', 30);";
	private static final int snapshotBatchSize = 50;
	@BeforeAll
	public static void beforeClass() throws SQLException {
		setTserverFlags("cdc_snapshot_batch_size=" + snapshotBatchSize);
		initializeYBContainer();
		TestHelper.dropAllSchemas();
	}

	@BeforeEach
	public void before() {
		initializeConnectorTestFramework();
	}

	@AfterEach
	public void after() throws Exception {
		stopConnector();
		TestHelper.executeDDL("drop_tables_and_databases.ddl");
	}

	@AfterAll
	public static void afterClass() {
		shutdownYBContainer();
	}

  @ParameterizedTest
  @MethodSource("io.debezium.connector.yugabytedb.TestHelper#streamTypeProviderForSnapshot")
  public void verifySnapshotIsResumedFromKey(boolean consistentSnapshot, boolean useSnapshot) throws Exception {
		TestHelper.dropAllSchemas();
		TestHelper.executeDDL("yugabyte_create_tables.ddl");

		final int recordsCount = 5_000;

		// insert rows in the table t1 with values <some-pk, 'Vaibhav', 'Kushwaha', 30>
		TestHelper.executeBulk(insertStmtFormat, recordsCount);

		YugabyteDBSnapshotChangeEventSource.TRACK_EXPLICIT_CHECKPOINTS = true;

		String dbStreamId = TestHelper.getNewDbStreamId("yugabyte", "t1", consistentSnapshot, useSnapshot);
		Configuration.Builder configBuilder = TestHelper.getConfigBuilder("public.t1", dbStreamId);
		configBuilder.with(YugabyteDBConnectorConfig.SNAPSHOT_MODE, YugabyteDBConnectorConfig.SnapshotMode.INITIAL.getValue());
		startEngine(configBuilder);
		awaitUntilConnectorIsReady();

		// Consume whatever records are available.
		int totalConsumedSoFar = consumeAllAvailableRecordsTill(1500);

		// Kill the connector after some seconds and consume whatever data is available.
		stopConnector();

		// There are changes that some records get published and are ready to consume while the
		// the connector was being stopped.
		totalConsumedSoFar += consumeAvailableRecords(record -> {});

		// Confirm whether there are no more records to consume.
		assertNoRecordsToConsume();

		// The last set explicit checkpoint can be obtained from the static variable.
		CdcSdkCheckpoint lastExplicitCheckpoint =
			YugabyteDBSnapshotChangeEventSource.LAST_EXPLICIT_CHECKPOINT;

		// The last explicit checkpoint should be the one stored in the state table, verify.
		YBClient ybClient = TestHelper.getYbClient(getMasterAddress());
		YBTable ybTable = TestHelper.getYbTable(ybClient, "t1");

		// Assuming that the table has only 1 tablet, get the first tablet and get its checkpoint.
		GetCheckpointResponse resp =
			ybClient.getCheckpoint(ybTable, dbStreamId, ybClient.getTabletUUIDs(ybTable).iterator().next());

		assertEquals(lastExplicitCheckpoint.getTerm(), resp.getTerm());
		assertEquals(lastExplicitCheckpoint.getIndex(), resp.getIndex());
		assertTrue(Arrays.equals(lastExplicitCheckpoint.getKey(), resp.getSnapshotKey()));

		// Start the connector again - this step will ensure that the connector is resuming the snapshot
		// and only starting the consumption from the point it left.
		startEngine(configBuilder);
		awaitUntilConnectorIsReady();

		// Only verifying the record count since the snapshot records are not ordered, so it may be
		// a little complex to verify them in the sorted order at the moment
		final int finalTotalConsumedSoFar = totalConsumedSoFar;
		List<SourceRecord> records = new ArrayList<>();
		waitAndFailIfCannotConsume(records, recordsCount - finalTotalConsumedSoFar);

		// Consume the remaining records as there can be duplicates records while resuming snapshot,
		// they should NOT be equal to what we have consumed before connector restart.
		LOGGER.info("Consuming remaining records (if available)");

		int remainingConsumedRecords = 0;
		for (int i = 0; i < 10; ++i) {
			remainingConsumedRecords += consumeAvailableRecords(record -> {});
			TestHelper.waitFor(Duration.ofSeconds(2));
		}

		LOGGER.info("Remaining consumed record count: {}", remainingConsumedRecords);
		assertNotEquals(finalTotalConsumedSoFar, remainingConsumedRecords);

		assertEquals(recordsCount - finalTotalConsumedSoFar, records.size());

		YugabyteDBSnapshotChangeEventSource.TRACK_EXPLICIT_CHECKPOINTS = false;
	}

  @ParameterizedTest
  @MethodSource("io.debezium.connector.yugabytedb.YugabyteDBSnapshotTest#streamTypeProviderForSnapshotWithColocation")
  public void verifyNoDataLossIfConnectorRestartDuringLastBatchConsumption (boolean consistentSnapshot, boolean useSnapshot, boolean colocation) throws Exception {
    /*
     * The objective of this test is to verify the connector starts in the snapshot phase and
     * consumes the all the snapshot records before switching to streaming phase in the
     * following scenario: Connector restarts after it has received the last snapshot batch but
     * kafka hasn't fully consumed the last batch.
     */
    TestHelper.dropAllSchemas();
    TestHelper.executeDDL("yugabyte_create_tables.ddl");
    createTablesInColocatedDB(colocation);

    final int recordsCount = 1000;
    final int totalRecordExpectedAfterPartialConsumption = recordsCount - snapshotBatchSize / 2;

    insertBulkRecordsInColocatedDB(recordsCount, "public.test_1");

    YugabyteDBSnapshotChangeEventSource.TRACK_EXPLICIT_CHECKPOINTS = true;

    String dbStreamId = TestHelper.getNewDbStreamId("colocated_database", "test_1", consistentSnapshot, useSnapshot);
    Configuration.Builder configBuilder = TestHelper.getConfigBuilder("colocated_database", "public.test_1", dbStreamId);
    configBuilder.with(YugabyteDBConnectorConfig.SNAPSHOT_MODE, YugabyteDBConnectorConfig.SnapshotMode.INITIAL.getValue());

    // Explicitly avoid sending half of the last batch to kafka
    startEngineWithPartialConsumptionOfLastBatch(configBuilder, totalRecordExpectedAfterPartialConsumption);
    awaitUntilConnectorIsReady();

    // Wait for kafka to receive all the expected records before consuming records from kafka topic.
    Awaitility.await()
        .atMost(Duration.ofSeconds(180))
        .until(() -> (getNonConsumedRecordCount() == totalRecordExpectedAfterPartialConsumption));

    // Consume 975 records (950 + 25 from last batch)
    int totalConsumedSoFar = consumeByTopic(totalRecordExpectedAfterPartialConsumption).recordsForTopic("test_server.public.test_1").size();
    assertNoRecordsToConsume();

    // Kill the connector
    stopConnector();

    // The last set explicit checkpoint can be obtained from the static variable.
    CdcSdkCheckpoint lastExplicitCheckpoint =
      YugabyteDBSnapshotChangeEventSource.LAST_EXPLICIT_CHECKPOINT;

    // The last explicit checkpoint should be the one stored in the state table, verify.
    YBClient ybClient = TestHelper.getYbClient(getMasterAddress());
    YBTable ybTable = TestHelper.getYbTable(ybClient, "test_1");

    // Assuming that the table has only 1 tablet, get the first tablet and get its checkpoint.
    GetCheckpointResponse resp =
      ybClient.getCheckpoint(ybTable, dbStreamId, ybClient.getTabletUUIDs(ybTable).iterator().next());

    assertEquals(lastExplicitCheckpoint.getTerm(), resp.getTerm());
    assertEquals(lastExplicitCheckpoint.getIndex(), resp.getIndex());
    assertArrayEquals(lastExplicitCheckpoint.getKey(), resp.getSnapshotKey());

    // Restart the connector
    YugabyteDBSnapshotChangeEventSource.TRACK_EXPLICIT_CHECKPOINTS = false;
    startEngine(configBuilder);
    awaitUntilConnectorIsReady();

    List<SourceRecord> recordsAfterRestart = new ArrayList<>();

    // We should receive the last 2 snapshot batch (500 records) again since we will be setting
    // from_op_id to the last explicit checkpoint (that points to start of the 2nd last batch) sent to the server
    // during the snapshot phase.
    waitAndFailIfCannotConsume(recordsAfterRestart, 2 * snapshotBatchSize);
    LOGGER.info("Remaining consumed record count: {}", recordsAfterRestart.size());
    assertNotEquals(totalConsumedSoFar, recordsAfterRestart.size());
    assertEquals(2 * snapshotBatchSize, recordsAfterRestart.size());
  }

  @ParameterizedTest
  @MethodSource("io.debezium.connector.yugabytedb.YugabyteDBSnapshotTest#streamTypeProviderForSnapshotWithColocation")
  public void verifyNoDataLossIfConnectorRestartsWithUnacknowledgedSnapshotRecords(boolean consistentSnapshot, boolean useSnapshot, boolean colocation) throws Exception {
    // Kafka acknowledges only the first 1,000 of 5,000 rows while the snapshot keeps reading ahead.
    // The checkpoint sent to the server must not pass the acknowledged row, so a restart loses nothing.
    TestHelper.dropAllSchemas();
    TestHelper.executeDDL("yugabyte_create_tables.ddl");
    createTablesInColocatedDB(colocation);

    final int recordsCount = 5_000;
    final int acknowledgedCount = 1_000;
    // ~2 KB rows so the 4 MB GetChanges bound splits the snapshot into several batches.
    TestHelper.executeInDatabase(String.format(
        "INSERT INTO test_1 SELECT i, repeat('x', 2000) FROM generate_series(1, %d) i;", recordsCount), DEFAULT_COLOCATED_DB_NAME);

    YugabyteDBSnapshotChangeEventSource.TRACK_EXPLICIT_CHECKPOINTS = true;
    long requestsBefore = YugabyteDBSnapshotChangeEventSource.SNAPSHOT_GET_CHANGES_REQUESTS.get();

    String dbStreamId = TestHelper.getNewDbStreamId(DEFAULT_COLOCATED_DB_NAME, "test_1", consistentSnapshot, useSnapshot);
    Configuration.Builder configBuilder = TestHelper.getConfigBuilder(DEFAULT_COLOCATED_DB_NAME, "public.test_1", dbStreamId);
    configBuilder.with(YugabyteDBConnectorConfig.SNAPSHOT_MODE, YugabyteDBConnectorConfig.SnapshotMode.INITIAL.getValue());

    startEngineWithPartialConsumptionOfLastBatch(configBuilder, acknowledgedCount, (success, message, error) -> {
      if (error != null) {
        LOGGER.error("Engine stopped: {}", message, error);
      }
    });
    awaitUntilConnectorIsReady();
    Awaitility.await()
        .atMost(Duration.ofSeconds(120))
        .until(() -> getNonConsumedRecordCount() == acknowledgedCount);
    waitUntilSnapshotStopsRequesting(requestsBefore);

    Set<Integer> ids = new HashSet<>();
    consumeAvailableRecords(record -> ids.add(idOf(record)));
    assertEquals(acknowledgedCount, ids.size());

    stopConnector();

    OpId acknowledged = lastAcknowledgedOpId();
    CdcSdkCheckpoint sent = YugabyteDBSnapshotChangeEventSource.LAST_EXPLICIT_CHECKPOINT;
    LOGGER.info("Acknowledged {} | last explicit checkpoint sent {}", acknowledged.toSerString(), sent);
    assertTrue(Arrays.compareUnsigned(keyOrEmpty(sent.getKey()), keyOrEmpty(acknowledged.getKey())) <= 0,
        "explicit checkpoint " + sent + " is ahead of the acknowledged record " + acknowledged.toSerString());

    YugabyteDBSnapshotChangeEventSource.TRACK_EXPLICIT_CHECKPOINTS = false;
    startEngine(configBuilder);
    awaitUntilConnectorIsReady();

    Awaitility.await()
        .atMost(Duration.ofSeconds(180))
        .until(() -> {
          consumeAvailableRecords(record -> ids.add(idOf(record)));
          return ids.size() == recordsCount;
        });
  }

  @Test
  public void verifySnapshotRequestPositionComparisonUsesSnapshotKey() {
    byte[] none = new byte[0];
    byte[] row999 = {71, 18, 16, 72, -128, 0, 0, 1, 33, 73, -128, 0, 0, 0, 0, 0, 3, -25};
    byte[] row7761 = {71, 18, 16, 72, -128, 0, 0, 1, 33, 73, -128, 0, 0, 0, 0, 0, 30, 81};
    CdcSdkCheckpoint acknowledged = new CdcSdkCheckpoint(1, 6, row999, 0, 7L);

    // Same term, index and time: the snapshot key decides.
    assertFalse(YugabyteDBSnapshotChangeEventSource.isAtOrBehind(new OpId(1, 6, row7761, -1, 7L), acknowledged));
    assertTrue(YugabyteDBSnapshotChangeEventSource.isAtOrBehind(new OpId(1, 6, none, -1, 7L), acknowledged));
    assertTrue(YugabyteDBSnapshotChangeEventSource.isAtOrBehind(new OpId(1, 6, row999, -1, 7L), acknowledged));
    // Different term, index or time: the OpId rule as before.
    assertTrue(YugabyteDBSnapshotChangeEventSource.isAtOrBehind(new OpId(-1, -1, none, -1, 0), acknowledged));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isAtOrBehind(new OpId(1, 7, none, -1, 7L), acknowledged));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isAtOrBehind(new OpId(1, 6, none, -1, 7L), null));
  }

  @Test
  public void verifyColocatedSnapshotBehindStreamingCheckpointIsTakenAgain() {
    byte[] none = new byte[0];
    byte[] key = {71, 18, 16, 72};
    OpId tabletCheckpoint = new OpId(2, 16, none, -1, 100L);

    // In progress (an empty key too, as a stream creates it): taken again if the tablet's row is past
    // it in op id and in time.
    assertTrue(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(key, 2, 10, 99L, tabletCheckpoint));
    assertTrue(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(none, 1, 30, 50L, tabletCheckpoint));
    // Resumed otherwise: the rows a stream creates (same time, the tablet's op id further on), one read on
    // an idle tablet whose row's safe time moved on, and one read at or after the row.
    assertFalse(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(none, 2, 15, 100L, tabletCheckpoint));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(key, 2, 16, 90L, tabletCheckpoint));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(key, 3, 1, 90L, tabletCheckpoint));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(key, 2, 16, 100L, tabletCheckpoint));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(key, 2, 20, 101L, tabletCheckpoint));
    // No snapshot in progress: nothing to take again.
    assertFalse(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(null, -1, -1, 0, tabletCheckpoint));
    // A tablet without a streaming position: nothing to compare with.
    assertFalse(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(key, 2, 10, 50L, null));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(key, 2, 10, 50L, new OpId(-1, -1, none, -1, 0)));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(key, 2, 10, 50L, new OpId(0, 0, none, -1, 100L)));
    // A row without a safe time compares by op id.
    assertTrue(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(key, 2, 10, 50L, new OpId(2, 16, none, -1, 0)));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(key, 2, 16, 0, new OpId(2, 16, none, -1, 1)));
    // Hybrid times compare unsigned.
    assertTrue(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(key, 2, 10, 100L, new OpId(2, 16, none, -1, Long.MIN_VALUE)));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint(key, 2, 10, Long.MIN_VALUE, tabletCheckpoint));
  }

  @Test
  public void verifyStreamingCheckpointPastFreshSnapshot() {
    byte[] none = new byte[0];

    // At or before the snapshot's op id and read time: streaming covers what the snapshot did not read.
    assertFalse(YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot(new OpId(2, 16, none, -1, 100L), 2, 16, 100L));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot(new OpId(2, 10, none, -1, 90L), 2, 16, 100L));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot(new OpId(1, 30, none, -1, 90L), 2, 16, 100L));
    // Ahead in one alone, as on an idle tablet (the row's safe time moved on, or a new term began): no
    // change lies in between.
    assertFalse(YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot(new OpId(2, 16, none, -1, 120L), 2, 16, 100L));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot(new OpId(1, 9, none, -1, 120L), 2, 10, 100L));
    assertFalse(YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot(new OpId(2, 17, none, -1, 100L), 2, 16, 100L));
    // Past both: streaming would skip changes committed after the snapshot was read.
    assertTrue(YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot(new OpId(2, 17, none, -1, 101L), 2, 16, 100L));
    assertTrue(YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot(new OpId(3, 1, none, -1, 101L), 2, 16, 100L));
    // A row without a safe time compares by op id.
    assertFalse(YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot(new OpId(2, 10, none, -1, 0), 2, 16, 100L));
    assertTrue(YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot(new OpId(2, 17, none, -1, 0), 2, 16, 100L));
    // Hybrid times compare unsigned.
    assertTrue(YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot(new OpId(2, 17, none, -1, Long.MIN_VALUE), 2, 16, 100L));
  }

  private static byte[] keyOrEmpty(byte[] key) {
    return key == null ? new byte[0] : key;
  }

  private OpId lastAcknowledgedOpId() {
    for (Map.Entry<String, ?> entry : offsetMapForRecords.entrySet()) {
      if (!entry.getKey().equals("transaction_id")) {
        return OpId.valueOf((String) entry.getValue());
      }
    }
    throw new IllegalStateException("no acknowledged offset");
  }

	private int consumeAllAvailableRecordsTill(long minimumRecordsToConsume) {
		AtomicInteger totalConsumedSoFar = new AtomicInteger();
		Awaitility.await()
			.atMost(Duration.ofSeconds(60))
			.until(() -> {
				int consumed = consumeAvailableRecords(record -> {
					LOGGER.debug("The record being consumed is " + record);
				});
				if (consumed > 0) {
					totalConsumedSoFar.addAndGet(consumed);
					LOGGER.debug("Consumed " + totalConsumedSoFar + " records");
				}

				return totalConsumedSoFar.get() >= 1500;
			});

		return totalConsumedSoFar.get();
	}
}
