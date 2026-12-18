/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.yugabytedb;

import java.sql.SQLException;
import java.time.Duration;
import java.util.*;
import java.util.Map.Entry;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.protobuf.ByteString;
import io.debezium.connector.yugabytedb.connection.HashPartition;
import io.debezium.connector.yugabytedb.util.YugabyteDBConnectorUtils;
import io.debezium.pipeline.source.AbstractSnapshotChangeEventSource;

import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yb.cdc.CdcService;
import org.yb.client.*;

import io.debezium.DebeziumException;
import io.debezium.connector.yugabytedb.connection.OpId;
import io.debezium.connector.yugabytedb.connection.YugabyteDBConnection;
import io.debezium.connector.yugabytedb.connection.ReplicationMessage.Operation;
import io.debezium.connector.yugabytedb.connection.pgproto.YbProtoReplicationMessage;
import io.debezium.connector.yugabytedb.spi.Snapshotter;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.pipeline.spi.SnapshotResult;
import io.debezium.relational.RelationalSnapshotChangeEventSource;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;
import io.debezium.util.ElapsedTimeStrategy;
import io.debezium.util.Metronome;
import io.debezium.util.Strings;

/**
 * Class to help processing the snapshot in YugabyteDB.
 *
 * @author Suranjan Kumar
 */

public class YugabyteDBSnapshotChangeEventSource extends AbstractSnapshotChangeEventSource<YBPartition, YugabyteDBOffsetContext> {
    private static final Logger LOGGER = LoggerFactory.getLogger(YugabyteDBSnapshotChangeEventSource.class);

    // Test only member variables, DO NOT try to modify in the source code.
    public static boolean FAIL_AFTER_BOOTSTRAP_GET_CHANGES;
    public static boolean FAIL_AFTER_SETTING_INITIAL_CHECKPOINT;
    public static boolean FAIL_WHEN_MARKING_SNAPSHOT_DONE;
    public static boolean TRACK_EXPLICIT_CHECKPOINTS = false;
    public static CdcSdkCheckpoint LAST_EXPLICIT_CHECKPOINT;
    public static final AtomicLong SNAPSHOT_GET_CHANGES_REQUESTS = new AtomicLong();

    private final YugabyteDBConnectorConfig connectorConfig;
    private final YugabyteDBSchema schema;
    private final SnapshotProgressListener snapshotProgressListener;
    private final YugabyteDBTaskContext taskContext;
    private final YugabyteDBEventDispatcher<TableId> dispatcher;
    protected final Clock clock;
    private final Snapshotter snapshotter;
    private final YugabyteDBConnection connection;
    private final YBClient syncClient;
    private OpId lastCompletelyProcessedLsn;

    private YugabyteDBTypeRegistry yugabyteDbTypeRegistry;
    private Map<String, CdcSdkCheckpoint> tabletToExplicitCheckpoint;
    protected Map<String, Long> tabletSafeTime;
    protected Map<String, YBTable> tableIdToTable;
    protected Set<String> shouldWaitForCallback;

    // This set will contain the tablets for which the server has sent the snapshot
    // end marker, but we have not received the callback from Kafka - this will ensure
    // that we do not end up sending redundant GetChanges calls.
    protected Set<String> tabletsWaitingForCallback;
    protected List<HashPartition> partitionRanges;

    private boolean snapshotComplete = false;

    // Per-tablet last heartbeat emit time (ms), to pace heartbeats through a long snapshot.
    private final Map<String, Long> tabletToLastSnapshotHeartbeatMs = new HashMap<>();
    // All tables of a colocated tablet stream from the tablet's streaming row in cdc_state, (tablet_id,
    // stream_id), and each table tracks its snapshot in a snapshot row of its own, (tablet_id,
    // stream_id_table_id). SetCDCCheckpoint has no table id, so on a colocated tablet it writes the
    // streaming row.
    //
    // Colocated tablets whose streaming row already had a checkpoint when this run started, or that this
    // run has set: SetCDCCheckpoint is not called on them again.
    private final Set<String> colocatedTabletsWithCheckpoint = new HashSet<>();
    // The streaming checkpoint (checkpoint and safe time of the streaming row) of each colocated tablet that
    // already had one when this run started. Streaming on the tablet resumes from there.
    private final Map<String, OpId> colocatedTabletStreamingCheckpoint = new HashMap<>();
    // YBPartitions, by id, whose snapshot is taken fresh on a tablet in colocatedTabletStreamingCheckpoint.
    // They are marked done together at the end of the phase, after the streaming row is read again.
    private final Map<String, YBPartition> freshSnapshotsOnStreamingTablets = new LinkedHashMap<>();
    private final long heartbeatIntervalMs;
    private Map<String, Long> lastGetChangesTime;
    private final String LAST_SNAPSHOT_RECORD_KEY = "LAST_SNAPSHOT_RECORD";

    // This timer is used to log the offset map periodically.
    private final ElapsedTimeStrategy offsetLogTimer;

    public YugabyteDBSnapshotChangeEventSource(YugabyteDBConnectorConfig connectorConfig,
                                               YugabyteDBTaskContext taskContext,
                                               Snapshotter snapshotter, YugabyteDBConnection connection,
                                               YugabyteDBSchema schema, YugabyteDBEventDispatcher<TableId> dispatcher, Clock clock,
                                               SnapshotProgressListener snapshotProgressListener) {
        super(connectorConfig, snapshotProgressListener);
        this.connectorConfig = connectorConfig;
        this.schema = schema;
        this.taskContext = taskContext;
        this.dispatcher = dispatcher;
        this.clock = clock;
        this.snapshotter = snapshotter;
        this.connection = connection;
        this.snapshotProgressListener = snapshotProgressListener;
        this.heartbeatIntervalMs = connectorConfig.getHeartbeatInterval().toMillis();

        AsyncYBClient asyncClient = new AsyncYBClient.AsyncYBClientBuilder(connectorConfig.masterAddresses())
            .defaultAdminOperationTimeoutMs(connectorConfig.adminOperationTimeoutMs())
            .defaultOperationTimeoutMs(connectorConfig.operationTimeoutMs())
            .defaultSocketReadTimeoutMs(connectorConfig.socketReadTimeoutMs())
            .numTablets(connectorConfig.maxNumTablets())
            .sslCertFile(connectorConfig.sslRootCert())
            .sslClientCertFiles(connectorConfig.sslClientCert(), connectorConfig.sslClientKey())
            .maxRpcAttempts(connectorConfig.maxRPCRetryAttempts())
            .sleepTime(connectorConfig.rpcRetrySleepTime())
            .build();
        
        this.syncClient = new YBClient(asyncClient);

        this.yugabyteDbTypeRegistry = taskContext.schema().getTypeRegistry();
        this.tabletToExplicitCheckpoint = new HashMap<>();
        this.tabletSafeTime = new HashMap<>();
        this.tableIdToTable = new HashMap<>();
        this.shouldWaitForCallback = new HashSet<>();
        this.tabletsWaitingForCallback = new HashSet<>();
        this.partitionRanges = new ArrayList<>();
        this.lastGetChangesTime = new HashMap<>();
        this.offsetLogTimer = connectorConfig.logCommitOffsetIntervalMs() > 0
                ? ElapsedTimeStrategy.constant(Clock.system(), connectorConfig.logCommitOffsetIntervalMs())
                : null;
    }

    @Override
    public SnapshotResult<YugabyteDBOffsetContext> execute(ChangeEventSourceContext context, YBPartition partition, YugabyteDBOffsetContext previousOffset)
            throws InterruptedException {
        SnapshottingTask snapshottingTask = getSnapshottingTask(partition, previousOffset);
        LOGGER.debug("Dispatcher in snapshot: {}", dispatcher);
        if (snapshottingTask.shouldSkipSnapshot()) {
            LOGGER.debug("Skipping snapshotting");
            return SnapshotResult.skipped(previousOffset);
        }

        delaySnapshotIfNeeded(context);

        final SnapshotContext<YBPartition, YugabyteDBOffsetContext> ctx;
        try {
            ctx = prepare(partition);
        }
        catch (Exception e) {
            LOGGER.error("Failed to initialize snapshot context.", e);
            throw new RuntimeException(e);
        }

        boolean completedSuccessfully = true;

        try {
            snapshotProgressListener.snapshotStarted(partition);
            Set<YBPartition> partitions = new YBPartition.Provider(connectorConfig).getPartitions();

            // For snapshot, set all partitions to use tableID as identifier.
            partitions.forEach(YBPartition::markTableAsColocated);

            LOGGER.info("Setting offsetContext/previousOffset for snapshot...");
            previousOffset = YugabyteDBOffsetContext.initialContextForSnapshot(this.connectorConfig, connection, clock, partitions);

            this.partitionRanges = YugabyteDBConnectorUtils.populatePartitionRanges(
              connectorConfig.getConfig().getString(YugabyteDBConnectorConfig.HASH_RANGES_LIST));

            return doExecute(context, partition, previousOffset, ctx, snapshottingTask);
        }
        catch (InterruptedException e) {
            completedSuccessfully = false;
            LOGGER.warn("Snapshot was interrupted before completion");
            throw e;
        }
        catch (Exception t) {
            completedSuccessfully = false;
            throw new DebeziumException(t);
        }
        finally {
            LOGGER.info("Snapshot - Final stage");
            complete(ctx);
            if (syncClient != null) {
                try {
                    LOGGER.info(" Closing the client after the snapshot completed.");
                    syncClient.close();
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }
            if (completedSuccessfully) {
                snapshotProgressListener.snapshotCompleted(partition);
            }
            else {
                snapshotProgressListener.snapshotAborted(partition);
            }
        }
    }

    private Stream<TableId> toTableIds(Set<TableId> tableIds, Pattern pattern) {
        return tableIds
                .stream()
                .filter(tid -> pattern.asPredicate().test(connectorConfig.getTableIdMapper().toString(tid)))
                .sorted();
    }

    private Set<TableId> sort(Set<TableId> capturedTables) throws Exception {
        String tableIncludeList = this.connectorConfig.tableIncludeList();
        if (tableIncludeList != null) {
            return Strings.listOfRegex(tableIncludeList, Pattern.CASE_INSENSITIVE)
                    .stream()
                    .flatMap(pattern -> toTableIds(capturedTables, pattern))
                    .collect(Collectors.toCollection(LinkedHashSet::new));
        }
        return capturedTables
                .stream()
                .sorted()
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    private Map<TableId, String> determineTablesForSnapshot(Map<String, YBTable> tableIdToTable) throws Exception {
      Map<TableId, String> res = new HashMap<>();

      Set<TableId> dbzTableIds = new HashSet<>();
      
      for (Entry<String, YBTable> entry : tableIdToTable.entrySet()) {
        res.put(
            YBClientUtils.getTableIdFromYbTable(this.syncClient, entry.getValue()), entry.getKey());
      }

      dbzTableIds = res.entrySet().stream().map(entry -> entry.getKey())
                        .collect(Collectors.toSet());

      // Get a list of filtered tables which are to be snapshotted
      Set<TableId> filteredTables = getDataCollectionsToBeSnapshotted(dbzTableIds)
                                        .collect(Collectors.toSet());

      res.keySet().removeIf(tableId -> !filteredTables.contains(tableId));
      
      return res;
    }

    protected boolean isSnapshotComplete() {
        return this.snapshotComplete;
    }

    @Override
    protected SnapshotResult<YugabyteDBOffsetContext> doExecute(ChangeEventSourceContext context, YugabyteDBOffsetContext previousOffset,
                                                                SnapshotContext<YBPartition, YugabyteDBOffsetContext> snapshotContext,
                                                                SnapshottingTask snapshottingTask)
            throws Exception {
      return SnapshotResult.skipped(previousOffset);
    }

    /**
     * To set the checkpoint on the service indicating that this is the initial checkpoint.
     * Technically, it means that we are trying to set the active time for the configured
     * stream ID and the passed tablet ID in the method.
     * @param tableId
     * @param tabletId
     * @throws Exception when the SetCheckpoint RPC fails on the service
     */
    protected void makeStreamActive(String tableId, String tabletId, boolean bootstrap) throws Exception {
      long term = bootstrap ? -1 : 0;
      long index = bootstrap ? -1 : 0;
      LOGGER.info("Setting checkpoint on tablet {} with {}.{}, will be taking snapshot now", tabletId, term, index);
      setCheckpointWithRetry(tableId, tabletId, term, index, bootstrap, null);
    }

    /**
     * On a consistent snapshot stream the server stops retaining a tablet, and removes its tables from the
     * stream, once nothing has polled it within cdcsdk_tablet_not_of_interest_timeout_secs (4 h) of the
     * stream's creation. A tablet this task streams but does not snapshot is first polled when the snapshot
     * phase ends, so its checkpoint is set again, unchanged, which updates its active time.
     */
    private void keepStreamActive(String tableId, String tabletId, OpId checkpoint) throws Exception {
      LOGGER.info("Setting checkpoint {}.{} (safe time {}) on tablet {} again, unchanged, it is not polled until"
                  + " the snapshot phase ends", checkpoint.getTerm(), checkpoint.getIndex(),
                  Long.toUnsignedString(checkpoint.getTime()), tabletId);
      setCheckpointWithRetry(tableId, tabletId, checkpoint.getTerm(), checkpoint.getIndex(), false,
                             checkpoint.getTime());
    }

    private void setCheckpointWithRetry(String tableId, String tabletId, long term, long index, boolean bootstrap,
                                        Long safeTime) throws Exception {
      short retryCount = 0;

      // The SetCDCCheckPoint RPC, relies on a cache to obtain a list of all the tservers.
      // In case of multi host port connection url, if one of the DB node goes down,
      // it takes some time for the cache to refresh and return correct tserver list.
      // This refresh time may be longer and hence we need additional number of retries here.
      int totalRetries = this.connectorConfig.maxConnectorRetries() * 5;

      while (retryCount <= totalRetries) {
        try {
          if (safeTime == null) {
            YBClientUtils.setCheckpoint(this.syncClient, this.connectorConfig.streamId(), tableId, tabletId, term,
              index, true /*initialCheckpoint */, bootstrap);
          } else {
            // Without a safe time the server sets the row's safe time to now.
            YBClientUtils.setCheckpoint(this.syncClient, this.connectorConfig.streamId(), tableId, tabletId, term,
              index, true /*initialCheckpoint */, bootstrap, safeTime);
          }

          // Reaching this point would mean that the process went through without failure
          return;
        } catch (Exception e) {
          YugabyteDBCdcErrorClassifier.throwIfFailFast(e);
          ++retryCount;

          if (retryCount > totalRetries) {
            LOGGER.error("Too many errors while trying to set checkpoint, "
                + "all {} retries failed.", totalRetries);

            throw e;
          }
          LOGGER.warn("Error while trying to set the checkpoint; will attempt "
              + "retry {} of {} after {} milli-seconds. Exception message: {}", retryCount,
              totalRetries,
              this.connectorConfig.connectorRetryDelayMs(), e.getMessage());
          LOGGER.debug("Stacktrace: ", e);

          try {
            final Metronome retryMetronome = Metronome
                .parker(Duration.ofMillis(connectorConfig.connectorRetryDelayMs()), Clock.SYSTEM);
            retryMetronome.pause();
          } catch (InterruptedException ie) {
            LOGGER.warn("Connector retry sleep interrupted by exception: {}", ie);
            Thread.currentThread().interrupt();
          }
        }
      }
    }

    /**
     * Decide if we need to take snapshot or do nothing if snapshot has completed previously
     */
    protected boolean isSnapshotRequired(GetCheckpointResponse getCheckpointResponse,
                                         YBPartition partition,
                                         Set<String> snapshotCompletedTablets,
                                         Set<String> snapshotCompletedPreviously) 
                                           throws Exception {
      if (hasSnapshotCompletedPreviously(getCheckpointResponse)) {
        LOGGER.info("Skipping snapshot for table {} tablet {} since tablet has streamed some data before",
                  partition.getTableId(), partition.getTabletId());
        snapshotCompletedTablets.add(partition.getId());
        snapshotCompletedPreviously.add(partition.getId());

        return false;
      } else {
        // Mark the stream as active by setting a checkpoint.
        if (!OpId.isValid(getCheckpointResponse.getTerm(), getCheckpointResponse.getIndex())) {
          // Set checkpoint with bootstrap as false and initialCheckpoint as true.
          // A call to set the checkpoint is required first otherwise we will get an error 
          // from the server side saying:
          // INTERNAL_ERROR[code 21]: Stream ID {} is expired for Tablet ID {}
          if (colocatedTabletsWithCheckpoint.contains(partition.getTabletId())) {
            LOGGER.info("Not setting the initial checkpoint for table {}, the streaming row of colocated tablet {}"
                        + " already has a checkpoint", partition.getTableId(), partition.getTabletId());
          } else {
            makeStreamActive(partition.getTableId(), partition.getTabletId(), false);
            if (tableIdToTable.get(partition.getTableId()).isColocated()) {
              colocatedTabletsWithCheckpoint.add(partition.getTabletId());
            }
          }
        }

        return true;
      }
    }

    /**
     * This method will ONLY be called when we are sure that we have to take the snapshot.
     * @param getCheckpointResponse
     * @return the from_op_id to start snapshot with
     */
    protected OpId getSnapshotStartLsn(GetCheckpointResponse getCheckpointResponse) {
      Objects.requireNonNull(getCheckpointResponse);

      if (getCheckpointResponse.getTerm() > 0 && getCheckpointResponse.getIndex() > 0) {
        // This is when we are already in the middle of the snapshot and we need to directly
        // resume snapshot from the checkpoint received from the service.
        return OpId.from(getCheckpointResponse);
      } else {
        // This is the case when we have either just bootstrapped snapshot or starting snapshot
        // for the first time.
        return YugabyteDBOffsetContext.snapshotStartLsn();
      }
    }

    /**
     * Whether a table's snapshot in progress on a colocated tablet is taken again, fresh, instead of
     * resumed: the tablet's streaming checkpoint has moved past it.
     */
    static boolean isSnapshotBehindStreamingCheckpoint(byte[] snapshotKey, long snapshotTerm, long snapshotIndex,
                                                      long snapshotTime, OpId tabletCheckpoint) {
      if (snapshotKey == null || tabletCheckpoint == null || tabletCheckpoint.getTerm() <= 0
          || tabletCheckpoint.getIndex() <= 0) {
        return false;
      }
      return isStreamingCheckpointPastSnapshot(tabletCheckpoint, snapshotTerm, snapshotIndex, snapshotTime);
    }

    /**
     * Whether streaming from the tablet's streaming checkpoint can skip changes that a snapshot read at
     * {@code snapshotTerm.snapshotIndex} and {@code snapshotTime} does not hold. Both are cuts of the
     * tablet's history, so that takes the checkpoint being ahead in op id and in time. Ahead in one alone
     * is common on an idle tablet, where the streaming row's safe time moves on and the snapshot reads at
     * the last write's time, and leaves nothing in between. A row without a safe time is compared by op id.
     */
    static boolean isStreamingCheckpointPastSnapshot(OpId tabletCheckpoint, long snapshotTerm, long snapshotIndex,
                                                     long snapshotTime) {
      boolean opIdPast = tabletCheckpoint.getTerm() != snapshotTerm ? tabletCheckpoint.getTerm() > snapshotTerm
                                                                     : tabletCheckpoint.getIndex() > snapshotIndex;
      if (Long.compareUnsigned(tabletCheckpoint.getTime(), 1) <= 0) {
        return opIdPast;
      }
      return opIdPast && Long.compareUnsigned(tabletCheckpoint.getTime(), snapshotTime) > 0;
    }

    /** The streaming checkpoint of a colocated tablet moved past a fresh snapshot of one of its tables. */
    static class StreamingCheckpointMovedException extends DebeziumException {
      StreamingCheckpointMovedException(String message) {
        super(message);
      }
    }

    private void completeSnapshot(YBPartition partition, YugabyteDBOffsetContext offsetContext) throws Exception {
      // Fresh snapshots on streaming tablets are marked done later, by markFreshSnapshotsDone.
      if (!freshSnapshotsOnStreamingTablets.containsKey(partition.getId())) {
        markSnapshotDoneOnServer(partition, offsetContext);
      }
    }

    /**
     * A fresh snapshot on a tablet that is already streaming is complete only if streaming resumes at or
     * before the snapshot's read point. Nothing in this task moves the streaming row during the snapshot
     * phase, but another client streaming the same stream can, such as an earlier instance of this task
     * that is still running. So these snapshots are marked done together, after reading the streaming
     * checkpoint again. Left unmarked, they are taken again on the next start.
     */
    private void markFreshSnapshotsDone(YugabyteDBOffsetContext offsetContext) throws Exception {
      if (freshSnapshotsOnStreamingTablets.isEmpty()) {
        return;
      }
      Map<String, OpId> streamingCheckpoints = new HashMap<>();
      for (YBPartition partition : freshSnapshotsOnStreamingTablets.values()) {
        String tabletId = partition.getTabletId();
        YBTable table = tableIdToTable.get(partition.getTableId());
        if (!streamingCheckpoints.containsKey(tabletId)) {
          streamingCheckpoints.put(tabletId, YBClientUtils.getOpIdFromGetTabletListResponse(
              YBClientUtils.getTabletListToPollForCDCWithRetry(syncClient, table, partition.getTableId(),
                                                               connectorConfig), tabletId));
        }
        OpId streamingCheckpoint = streamingCheckpoints.get(tabletId);
        // The table's snapshot row is not marked done yet, so it still has the snapshot's op id and read time.
        GetCheckpointResponse snapshotRow =
            YBClientUtils.getCheckpointWithRetry(connectorConfig, syncClient, table, tabletId);
        if (streamingCheckpoint == null || snapshotRow.getSnapshotKey() == null) {
          LOGGER.warn("Cannot compare the streaming checkpoint {} of colocated tablet {} with the snapshot of table {}"
                      + " (snapshot row {}.{}, key present: {})", streamingCheckpoint, tabletId,
                      partition.getTableId(), snapshotRow.getTerm(), snapshotRow.getIndex(),
                      snapshotRow.getSnapshotKey() != null);
          continue;
        }
        if (isStreamingCheckpointPastSnapshot(streamingCheckpoint, snapshotRow.getTerm(), snapshotRow.getIndex(),
                                              snapshotRow.getSnapshotTime())) {
          throw new StreamingCheckpointMovedException(String.format(
              "The streaming checkpoint of colocated tablet %s is at %d.%d (safe time %s), past the snapshot of"
                  + " table %s read at %d.%d (time %s). Another client streaming this stream moved it, such as"
                  + " an earlier task that is still running. The snapshot is not marked complete: restart the"
                  + " connector to take it again.",
              tabletId, streamingCheckpoint.getTerm(), streamingCheckpoint.getIndex(),
              Long.toUnsignedString(streamingCheckpoint.getTime()), partition.getTableId(), snapshotRow.getTerm(),
              snapshotRow.getIndex(), Long.toUnsignedString(snapshotRow.getSnapshotTime())));
        }
      }
      LOGGER.info("Marking the fresh snapshots of {} done after reading the streaming checkpoints again",
                  freshSnapshotsOnStreamingTablets.keySet());
      for (YBPartition partition : freshSnapshotsOnStreamingTablets.values()) {
        markSnapshotDoneOnServer(partition, offsetContext);
      }
      freshSnapshotsOnStreamingTablets.clear();
    }

    /**
     * Use the {@link GetTabletListToPollForCDCResponse} and the populated {@code partitionRanges}
     * to verify if the tablets in the response should be a part of this task. The logic only
     * adds the tablets in the response which are contained in the parent partition ranges. Note
     * that this method also assumes that the object {@code partitionRanges} is already populated.
     *
     * @param tableId the tableUUID for which the {@link GetTabletListToPollForCDCResponse} is passed
     * @param response of type {@link GetTabletListToPollForCDCResponse}
     * @param res a list of {@link Pair} to be populated where each pair is {@code <tableId, tabletId>}
     */
    protected void populateTabletPairList(String tableId,
                                          GetTabletListToPollForCDCResponse response,
                                          List<Pair<String, String>> res) {
      // Verify that the partitionRanges are already populated.
      Objects.requireNonNull(partitionRanges);
      assert !partitionRanges.isEmpty();

      // Iterate over the stored partitions and add valid tablets for streaming.
      for (CdcService.TabletCheckpointPair pair : response.getTabletCheckpointPairList()) {
        HashPartition hp = HashPartition.from(pair, tableId);

        for (HashPartition parent : partitionRanges) {
          if (parent.containsPartition(hp)) {
            res.add(new ImmutablePair<>(hp.getTableId(), hp.getTabletId()));
          }
        }
      }
    }

    /**
     * Emit a heartbeat for the tablet if its interval has elapsed. A snapshot can run for a long time
     * and a single beat at completion would be lost if the task died before it was flushed.
     */
    private void maybeEmitSnapshotHeartbeat(YBPartition part, YugabyteDBOffsetContext offsetContext) {
        if (!dispatcher.heartbeatsEnabled()) {
            return;
        }

        long currentTimeMs = clock.currentTimeInMillis();
        Long lastHeartbeatMs = tabletToLastSnapshotHeartbeatMs.putIfAbsent(part.getId(), currentTimeMs);
        if (lastHeartbeatMs == null || currentTimeMs - lastHeartbeatMs < heartbeatIntervalMs) {
            return;
        }

        try {
            dispatcher.dispatchHeartbeatEvent(part, offsetContext.getOffset(part));
            tabletToLastSnapshotHeartbeatMs.put(part.getId(), currentTimeMs);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    protected SnapshotResult<YugabyteDBOffsetContext> doExecute(ChangeEventSourceContext context, YBPartition partition, YugabyteDBOffsetContext previousOffset,
                                                                SnapshotContext<YBPartition, YugabyteDBOffsetContext> snapshotContext,
                                                                SnapshottingTask snapshottingTask)
            throws Exception {
      LOGGER.info("Starting the snapshot process now");
      colocatedTabletsWithCheckpoint.clear();
      colocatedTabletStreamingCheckpoint.clear();
      freshSnapshotsOnStreamingTablets.clear();

      // Get the list of tablets
      List<Pair<String, String>> tableToTabletIds = new ArrayList<>();

      Set<String> tableUUIDs = partitionRanges.stream().map(HashPartition::getTableId).collect(Collectors.toSet());
      for (String tableUUID : tableUUIDs) {
        YBTable ybTable = syncClient.openTableByUUID(tableUUID);
        tableIdToTable.put(tableUUID, ybTable);

        GetTabletListToPollForCDCResponse resp =
            YBClientUtils.getTabletListToPollForCDCWithRetry(syncClient, ybTable, tableUUID, connectorConfig);
        populateTabletPairList(tableUUID, resp, tableToTabletIds);

        if (ybTable.isColocated() && resp.getTabletCheckpointPairListSize() > 0) {
          String tabletId = resp.getTabletCheckpointPairList().get(0).getTabletLocations().getTabletId().toStringUtf8();
          OpId tabletCheckpoint = YBClientUtils.getOpIdFromGetTabletListResponse(resp, tabletId);
          // A row at 0.0 was only set by an earlier SetCDCCheckpoint and has no position to keep.
          if (tabletCheckpoint.getTerm() > 0 && tabletCheckpoint.getIndex() > 0
              && !colocatedTabletStreamingCheckpoint.containsKey(tabletId)) {
            LOGGER.info("Colocated tablet {} is already streaming from checkpoint {}.{} (safe time {})", tabletId,
                        tabletCheckpoint.getTerm(), tabletCheckpoint.getIndex(),
                        Long.toUnsignedString(tabletCheckpoint.getTime()));
            colocatedTabletStreamingCheckpoint.put(tabletId, tabletCheckpoint);
            colocatedTabletsWithCheckpoint.add(tabletId);
          }
        }
      }

      Map<TableId, String> filteredTableIdToUuid = determineTablesForSnapshot(tableIdToTable);
      Set<Pair<String, String>> tableToTabletForSnapshot = new HashSet<>();

      Map<String, Boolean> schemaNeeded = new HashMap<>();
      Set<String> snapshotCompletedTablets = new HashSet<>();
      Set<String> snapshotCompletedPreviously = new HashSet<>();

      // Tablets known to have been polled since the stream was created: those with a table in the snapshot list,
      // which a snapshot polls, and colocated tablets whose streaming row is past a table's own row.
      Set<String> tabletsPolled = new HashSet<>();
      for (Pair<String, String> entry : tableToTabletIds) {
        if (filteredTableIdToUuid.containsValue(entry.getKey())) {
          tabletsPolled.add(entry.getValue());
        }
      }
      // Tablets that may not have been polled since the stream was created, with a table of each and the row's
      // checkpoint.
      Map<String, Pair<String, OpId>> tabletsToKeepActive = new LinkedHashMap<>();

      for (Pair<String, String> entry : tableToTabletIds) {
        // We can use tableIdToTable.get(entry.getKey()).isColocated() to get actual status.
        String tableId = entry.getKey();
        String tabletId = entry.getValue();
        YBPartition p = new YBPartition(tableId, tabletId, true /* colocated */);

        GetCheckpointResponse resp =
            YBClientUtils.getCheckpointWithRetry(connectorConfig, syncClient, tableIdToTable.get(tableId), tabletId);
        LOGGER.info("Checkpoint before snapshotting tablet {}: Term {} Index {} SnapshotKey: {}",
                    tabletId, resp.getTerm(), resp.getIndex(), Arrays.toString(resp.getSnapshotKey()));

        OpId startLsn = OpId.from(resp);
        if (filteredTableIdToUuid.containsValue(tableId)) {
          // We need to take the snapshot for this table.
          tableToTabletForSnapshot.add(entry);

          if (isSnapshotRequired(resp, p, snapshotCompletedTablets, snapshotCompletedPreviously)) {
            startLsn = getSnapshotStartLsn(resp);
            OpId tabletCheckpoint = colocatedTabletStreamingCheckpoint.get(tabletId);
            if (tabletCheckpoint != null) {
              if (isSnapshotBehindStreamingCheckpoint(resp.getSnapshotKey(), resp.getTerm(), resp.getIndex(),
                                                      resp.getSnapshotTime(), tabletCheckpoint)) {
                LOGGER.info("Taking the snapshot of table {} again from the start: the streaming checkpoint of"
                            + " colocated tablet {} is at {}.{} (safe time {}), past the snapshot in progress at"
                            + " {}.{} (time {})", tableId, tabletId, tabletCheckpoint.getTerm(),
                            tabletCheckpoint.getIndex(), Long.toUnsignedString(tabletCheckpoint.getTime()),
                            resp.getTerm(), resp.getIndex(), Long.toUnsignedString(resp.getSnapshotTime()));
                startLsn = YugabyteDBOffsetContext.snapshotStartLsn();
              }
              if (startLsn.equals(YugabyteDBOffsetContext.snapshotStartLsn())) {
                freshSnapshotsOnStreamingTablets.put(p.getId(), p);
              }
            }
            // Add only those tablets for which we are planning to take a snapshot.
            shouldWaitForCallback.add(p.getId());
          }
        } else {
          // At this stage we know that the particular table is not a part of the
          // snapshot.include.collection.list so we simply need to bootstrap the tablet
          // for streaming.
          LOGGER.info("Skipping the table {} tablet {} since it is not a part of the"
                      + " snapshot.include.collection.list", entry.getKey(), entry.getValue());
          // Bootstrapping moves the tablet's row to the latest op. Doing it on every task start skips what
          // was written while the connector was down, so a row that is already set keeps its checkpoint.
          boolean colocated = tableIdToTable.get(tableId).isColocated();
          if (colocated ? colocatedTabletsWithCheckpoint.contains(tabletId)
                        : resp.getTerm() > 0 && resp.getIndex() > 0) {
            LOGGER.info("Not bootstrapping table {} tablet {}, the tablet's cdc_state row is already set",
                        tableId, tabletId);
            // Only a row nothing has polled since the stream was created is at risk. On a consistent snapshot
            // stream such a row still has the empty snapshot key and the safe time the stream gave every row of
            // the tablet. Setting the checkpoint again writes that key, and a row with a key holds the tablet's
            // history until streaming clears it, so rows known to have been polled are left alone. A colocated
            // tablet's streaming row does not show its key here. It has been polled if it is past a table's own
            // row, as the calls that move a table's own row also poll the tablet.
            if (!tabletsPolled.contains(tabletId)) {
              OpId streamingCheckpoint = colocatedTabletStreamingCheckpoint.get(tabletId);
              if (!colocated && resp.getSnapshotKey() != null && resp.getSnapshotKey().length == 0) {
                tabletsToKeepActive.putIfAbsent(tabletId, Pair.of(tableId, new OpId(resp.getTerm(), resp.getIndex(),
                    "".getBytes(), 0, resp.getSnapshotTime())));
              } else if (colocated && streamingCheckpoint != null) {
                if (resp.getTerm() > 0 && resp.getIndex() > 0
                    && isStreamingCheckpointPastSnapshot(streamingCheckpoint, resp.getTerm(), resp.getIndex(),
                                                         resp.getSnapshotTime())) {
                  tabletsPolled.add(tabletId);
                } else {
                  tabletsToKeepActive.putIfAbsent(tabletId, Pair.of(tableId, streamingCheckpoint));
                }
              }
            }
          } else {
            makeStreamActive(tableId, tabletId, true);
            if (colocated) {
              colocatedTabletsWithCheckpoint.add(tabletId);
            }
          }
        }

        previousOffset.initSourceInfo(p, this.connectorConfig, startLsn);
        tabletToExplicitCheckpoint.put(p.getId(), startLsn.toCdcSdkCheckpoint());
        schemaNeeded.put(p.getId(), Boolean.TRUE);
        LOGGER.debug("Previous offset for table {} tablet {} is {}", p.getTableId(),
                     p.getTabletId(), previousOffset);
      }

      for (Map.Entry<String, Pair<String, OpId>> entry : tabletsToKeepActive.entrySet()) {
        String tabletId = entry.getKey();
        if (!tabletsPolled.contains(tabletId)) {
          keepStreamActive(entry.getValue().getLeft(), tabletId, entry.getValue().getRight());
        }
      }

      if (FAIL_AFTER_SETTING_INITIAL_CHECKPOINT) {
        throw new RuntimeException("[TEST ONLY] Throwing error explicitly after setting initial checkpoint");
      }

      short retryCount = 0;

      // Helper internal variable to log GetChanges request at regular intervals.
      long lastLoggedTimeForGetChanges = System.currentTimeMillis();

      // Track if we received data in the last iteration for adaptive polling
      boolean receivedDataInLastIteration = true;

      while (context.isRunning() && retryCount <= this.connectorConfig.maxConnectorRetries()) {
        try {
            while (context.isRunning() && (previousOffset.getStreamingStoppingLsn() == null)) {
              for (Pair<String, String> tableIdToTabletId : tableToTabletForSnapshot) {
                // Use adaptive polling: shorter interval when receiving data, longer when idle
                long pollInterval = receivedDataInLastIteration
                        ? connectorConfig.cdcPollIntervalActiveMs()
                        : connectorConfig.cdcPollIntervalIdleMs();
                // Pause for the specified duration before asking for a new set of snapshot records from the server
                LOGGER.debug("Pausing for {} milliseconds before polling further (active={})",
                        pollInterval, receivedDataInLastIteration);
                final Metronome pollIntervalMetronome = Metronome.parker(Duration.ofMillis(pollInterval), Clock.SYSTEM);
                pollIntervalMetronome.pause();

                String tableUUID = tableIdToTabletId.getKey();
                YBTable table = tableIdToTable.get(tableUUID);

                String tabletId = tableIdToTabletId.getValue();
                YBPartition part = new YBPartition(tableUUID, tabletId, true /* colocated */);

                maybeEmitSnapshotHeartbeat(part, previousOffset);

                 // Check if snapshot is completed here, if it is, then break out of the loop
                if (snapshotCompletedTablets.size() == tableToTabletForSnapshot.size()) {
                    markFreshSnapshotsDone(previousOffset);
                    LOGGER.info("Snapshot completed for all the tablets");
                    this.snapshotComplete = true;
                    // Emit one heartbeat per tablet at snapshot completion so each tablet's checkpoint is
                    // flushed at the snapshot boundary.
                    if (dispatcher.heartbeatsEnabled()) {
                        for (Pair<String, String> tablet : tableToTabletForSnapshot) {
                            YBPartition hbPartition = new YBPartition(tablet.getKey(), tablet.getValue(), true);
                            dispatcher.dispatchHeartbeatEvent(hbPartition, previousOffset.getOffset(hbPartition));
                        }
                    }
                    return SnapshotResult.completed(previousOffset);
                }

                // Skip the tablet if snapshot has already been taken for this tablet
                if (snapshotCompletedTablets.contains(part.getId())) {
                  LOGGER.debug("Skipping partition {} from GetChanges since it has completed snapshot", part.getId());
                  continue;
                }

                // If the tablets are waiting for callback for the last snapshot record, check whether the snapshot has
                // completed, if not then check if the last GetChanges call has elapsed a delay indicating that we
                // should publish the last snapshot record again.
                if (tabletsWaitingForCallback.contains(part.getId()) && taskContext.shouldEnableExplicitCheckpointing()) {
                  doSnapshotCompletionCheck(part, snapshotCompletedTablets, tabletsWaitingForCallback, previousOffset);

                  continue;
                }

                // Stores the READ records received in a single GetChanges call
                long readRecordsReceived = 0;

                CdcSdkCheckpoint explicitCdcSdkCheckpoint = null;
                OpId cp = previousOffset.snapshotLSN(part);

                if (taskContext.shouldEnableExplicitCheckpointing()) {
                  CdcSdkCheckpoint checkpoint = getExplicitCheckpoint(part, cp);

                  // If the checkpoint in tabletToExplicitCheckpoint map corresponds to the last record's checkpoint
                  // of last snapshot batch, it means kafka has consumed the last record. So, we should
                  // not poll on this tablet anymore, instead mark snapshot done for this tablet.
                  if (checkpoint != null && isLastSnapshotRecordOfLastBatch(OpId.from(checkpoint))) {
                    LOGGER.debug("Already received the last record's modified checkpoint in kafka's callback. " +
                            "Discontinuing polling on tablet {}", part.getId());
                    completeSnapshot(part, previousOffset);
                    LOGGER.info("Adding {} to the list of snapshot completed tablets", part.getId());
                    snapshotCompletedTablets.add(part.getId());
                    tabletsWaitingForCallback.removeIf(t -> t.equals(part.getId()));
                    continue;
                  }
                  explicitCdcSdkCheckpoint = checkpoint;
                }

                if (connectorConfig.logGetChanges() || LOGGER.isDebugEnabled()
                    || (System.currentTimeMillis() >= (lastLoggedTimeForGetChanges + connectorConfig.logGetChangesIntervalMs()))) {
                  LOGGER.info("Requesting snapshot for table {} tablet {}, explicit_checkpoint: {} from_op_id: {}",
                    table.getName(), part.getId(), explicitCdcSdkCheckpoint, cp.toSerString());
                  lastLoggedTimeForGetChanges = System.currentTimeMillis();
                }

                if (!context.isRunning()) {
                  LOGGER.info("Connector has been stopped");
                  break;
                }

                GetChangesResponse resp = this.syncClient.getChangesCDCSDK(table,
                    connectorConfig.streamId(), tabletId, cp.getTerm(), cp.getIndex(), cp.getKey(),
                    cp.getWrite_id(), cp.getTime(), schemaNeeded.get(part.getId()),
                    explicitCdcSdkCheckpoint,
                    tabletSafeTime.getOrDefault(part.getId(), -1L));
                lastGetChangesTime.put(part.getId(), System.currentTimeMillis());

                if (TRACK_EXPLICIT_CHECKPOINTS) {
                  LAST_EXPLICIT_CHECKPOINT = explicitCdcSdkCheckpoint;
                  SNAPSHOT_GET_CHANGES_REQUESTS.incrementAndGet();
                }

                OpId finalOpId = new OpId(resp.getTerm(), resp.getIndex(), resp.getKey(),
                        resp.getWriteId(), resp.getSnapshotTime());
                LOGGER.debug("Final OpId for tablet {} is {}", part.getId(), finalOpId);

                // Track if we received data for adaptive polling
                int recordCount = resp.getResp().getCdcSdkProtoRecordsList().size();
                receivedDataInLastIteration = (recordCount > 0);

                // Process the response
                for (int idx = 0; idx < recordCount; idx++) {
                  CdcService.CDCSDKProtoRecordPB record = resp.getResp().getCdcSdkProtoRecords(idx);
                  CdcService.RowMessage m = record.getRowMessage();
                  YbProtoReplicationMessage message =
                    new YbProtoReplicationMessage(m, this.yugabyteDbTypeRegistry);

                  String pgSchemaName = m.getPgschemaName();

                  OpId lsn = new OpId(record.getCdcSdkOpId().getTerm(),
                                            record.getCdcSdkOpId().getIndex(),
                                            record.getCdcSdkOpId().getWriteIdKey().toByteArray(),
                                            record.getCdcSdkOpId().getWriteId(),
                                            resp.getSnapshotTime());

                  if (message.isLastEventForLsn()) {
                    lastCompletelyProcessedLsn = lsn;
                  }

                  try {
                    if (message.isTransactionalMessage()) {
                      // Ideally there shouldn't be any BEGIN-COMMIT record while streaming
                      // the snapshot, if one is encountered then log a warning so the user knows
                      // that some debugging is required
                      LOGGER.warn("Transactional record of type {} encountered while snapshotting the table", message.getOperation().toString());
                    } else if (message.isDDLMessage()) {
                      LOGGER.debug("For table {}, received a DDL record {}",
                                  message.getTable(), message.getSchema());

                      schemaNeeded.put(part.getId(), Boolean.FALSE);

                      TableId tId = null;
                      if (message.getOperation() != Operation.NOOP) {
                        if (connectorConfig.isYSQLDbType()) {

                          tId = YugabyteDBSchema.createTableIdWithoutCatalog(
                            pgSchemaName, message.getTable());
                        } else {
                          tId = YugabyteDBSchema.parseWithKeyspace(message.getTable(), connectorConfig.databaseName());
                        }
                        Objects.requireNonNull(tId);
                      }
                      // Getting the table with the help of the schema.
                      Table t = schema.tableForTablet(tId, tabletId);
                      if (YugabyteDBSchema.shouldRefreshSchema(t, message.getSchema())) {
                        // If we fail to achieve the table, that means we have not specified
                        // correct schema information. Now try to refresh the schema.
                        if (connectorConfig.isYSQLDbType()) {
                          schema.refreshSchemaWithTabletId(tId, message.getSchema(), pgSchemaName, tabletId);
                        } else {
                          schema.refreshSchemaWithTabletId(tId, message.getSchema(), tId.catalog(), tabletId);
                        }
                      }
                    } else {
                      // DML event
                      LOGGER.debug("For table {}, received a DML record {}",
                                  message.getTable(), record);

                      TableId tId = null;
                      if (message.getOperation() != Operation.NOOP) {
                        if (connectorConfig.isYSQLDbType()) {
                          tId = YugabyteDBSchema.createTableIdWithoutCatalog(
                            pgSchemaName, message.getTable());
                        } else {
                          tId = YugabyteDBSchema.parseWithKeyspace(message.getTable(), connectorConfig.databaseName());
                        }
                        Objects.requireNonNull(tId);
                        readRecordsReceived += 1;

                        // If the DML record is the last snapshot record of the last snapshot batch, set all the fields
                        // of Opid to max values and snapshot key to LAST_SNAPSHOT_RECORD.
                        if (isSnapshotCompleteMarker(finalOpId) &&
                                (idx == (resp.getResp().getCdcSdkProtoRecordsList().size() - 1))) {
                          LOGGER.info("Modifying record checkpoint for last snapshot record of the last snapshot batch");
                          lsn = getIdentificationMarkerForLastSnapshotRecord();
                        }
                      }

                      // In case of snapshots, we do not want to ignore tableUUID while updating
                      // OpId value for a table-tablet pair.
                      previousOffset.updateRecordPosition(part, lsn, lastCompletelyProcessedLsn,
                                                          message.getRawCommitTime(),
                                                          String.valueOf(message.getTransactionId()),
                                                          tId, message.getRecordTime());

                      boolean dispatched = (message.getOperation() != Operation.NOOP) &&
                          dispatcher.dispatchDataChangeEvent(part, tId,
                              new YugabyteDBChangeRecordEmitter(part, previousOffset, clock,
                                                                this.connectorConfig, schema,
                                                                connection, tId, message,
                                                                connectorConfig.isYSQLDbType() ? pgSchemaName : tId.catalog(), tabletId,
                                                                taskContext.isBeforeImageEnabled()));

                      LOGGER.debug("Dispatched snapshot record successfully");
                    }
                  } catch (InterruptedException e) {
                    LOGGER.error("Exception while processing messages for snapshot: " + e);
                    throw e;
                  }
                }

                // During the snapshot consumption phase, if the response doesn't have any record,
                // it is safe to assume that we should not wait for the callback to come and that we
                // can proceed further in processing this particular tablet.
                if (!isTabletInPreSnapshotBootstrapState(part, previousOffset) && readRecordsReceived == 0) {
                  LOGGER.info("Should not wait for callback on tablet {}", part.getId());
                  shouldWaitForCallback.remove(part.getId());
                }

                /*
                   This block checks and validates for two scenarios:
                   1. Explicit checkpointing:
                      a. In case of explicit, check whether the checkpoint received in the callback
                         is the checkpoint complete marker so that the snapshot can be marked as
                         completed.
                      b. If the explicit checkpoint is not the snapshot end marker, there is
                         a possibility that the finalOpId received above in the response is the
                         snapshot complete marker - add the tablet to the set so that we do not end
                         up calling redundant GetChanges
                   2. Implicit checkpointing:
                      a. In this case, only checking the response final_op_id is enough to mark
                         the snapshot as completed.
                 */
                if (taskContext.shouldEnableExplicitCheckpointing()) {
                  // snapshotCompletedTablets contain the tablets for which the following two
                  // conditions are met:
                  // 1. The server has sent the snapshot end marker.
                  // 2. In case of EXPLICIT checkpointing - Kafka has sent the callback so we are
                  //    sure we have received the data.
                  //
                  // Now over here, the additional set i.e. tabletsWaitingForCallback is for cases
                  // of EXPLICIT checkpointing only where the above point 2 is not satisfied,
                  // so that we know that server has sent the data (1 is satisfied) but
                  // Kafka hasn't acknowledged the message's presence. If we always add the
                  // tabletId to snapshotCompletedTablets - there is a chance that when the
                  // connector crashes, we may lose some data since we may not have published them
                  // to Kafka yet.
                  CdcSdkCheckpoint explicitCheckpoint = tabletToExplicitCheckpoint.get(part.getId());
                  if (explicitCheckpoint != null && isSnapshotCompleteMarker(OpId.from(explicitCheckpoint))) {
                    // This will mark the snapshot completed for the tablet
                    completeSnapshot(part, previousOffset);
                    snapshotCompletedTablets.add(part.getId());
                    // Remove the tablet from the set.
                    tabletsWaitingForCallback.removeIf(t -> t.equals(part.getId()));
                    LOGGER.info("E: Snapshot completed for tablet {} belonging to table {} ({})",
                      part.getTabletId(), table.getName(), part.getTableId());
                  } else if (isSnapshotCompleteMarker(finalOpId)) {
                    // Add it to tablets waiting for callback only during snapshot consumption phase so that the
                    // connector doesn't end up calling GetChanges for the same again.
                    if (!isTabletInPreSnapshotBootstrapState(part, previousOffset) &&
                            shouldWaitForCallback.contains(part.getId())) {
                      if (!tabletsWaitingForCallback.contains(part.getId())) {
                        LOGGER.info("Adding tablet {} of table {} ({}) to wait-list",
                                    part.getId(), table.getName(), part.getTableId());
                        tabletsWaitingForCallback.add(part.getId());
                      }
                    } else {
                      completeSnapshot(part, previousOffset);
                      LOGGER.info("Adding {} to the list of snapshot completed tablets", part.getId());
                      snapshotCompletedTablets.add(part.getId());
                      // Ideally, a tablet shouldnt be present in tabletsWaitingForCallback set if the flow reaches
                      // this point. This is just a safety mechanism to ensure that snapshotCompletedTablets &
                      // tabletsWaitingForCallback are always mutually exclusive.
                      tabletsWaitingForCallback.removeIf(t -> t.equals(part.getId()));
                    }
                  }
                } else if (!taskContext.shouldEnableExplicitCheckpointing() && isSnapshotCompleteMarker(finalOpId)) {
                  completeSnapshot(part, previousOffset);
                  snapshotCompletedTablets.add(part.getId());
                  LOGGER.info("I: Snapshot completed for tablet {} belonging to table {} ({})",
                    part.getTabletId(), table.getName(), part.getTableId());
                }

                previousOffset.updateWalPosition(part, finalOpId);

                tabletSafeTime.put(part.getId(), resp.getResp().getSafeHybridTime());
            }
            
            // Reset the retry count here indicating that if the flow has reached here then
            // everything succeeded without any exceptions
            retryCount = 0;

            // This flag is only meant for testing purposes only.
            if (FAIL_AFTER_BOOTSTRAP_GET_CHANGES) {
              throw new RuntimeException("[TEST ONLY] Throwing error explicitly after bootstrap snapshot GetChanges call");
            }
          }
        } catch (Exception e) {
          if (e instanceof StreamingCheckpointMovedException) {
            throw e;
          }
          YugabyteDBCdcErrorClassifier.throwIfFailFast(e);
          ++retryCount;

          if (retryCount > this.connectorConfig.maxConnectorRetries()) {
            LOGGER.error("Too many errors while trying to stream the snapshot, "
                         + "all {} retries failed.", this.connectorConfig.maxConnectorRetries());
            
            LOGGER.info("Tablets in the failed task:");
            for (Pair<String, String> entry : tableToTabletIds) {
              LOGGER.info("Tablet: {} table: {}({})", 
                          entry.getValue() /* tablet UUID */,
                          tableIdToTable.get(entry.getKey()).getName() /* table name */,
                          entry.getKey() /* table UUID */);
            }

            throw e;
          }

          LOGGER.warn("Error while trying to get the snapshot from the server; will attempt " 
                      + "retry {} of {} after {} milli-seconds. Exception: {}", retryCount, 
                       this.connectorConfig.maxConnectorRetries(), 
                       this.connectorConfig.connectorRetryDelayMs(), e);

          try {
            final Metronome retryMetronome = Metronome.parker(Duration.ofMillis(connectorConfig.connectorRetryDelayMs()), Clock.SYSTEM);
            retryMetronome.pause();
          } catch (InterruptedException ie) {
            LOGGER.warn("Connector retry sleep interrupted by exception: {}", ie);
            Thread.currentThread().interrupt();
          }
        }
      }

      if (!context.isRunning()) {
        // Context can be set to not running in tests because of multiple reasons and hence will
        // lead to a snapshot result aborted. However, in tests, the validation of records will
        // ensure that records are received by the consumer properly.
        LOGGER.warn("Sending an aborted snapshot result because context is set to not running");
      }

      // If the flow comes at this stage then it either failed or was aborted by
      // some user interruption
      return SnapshotResult.aborted();
    }

  /**
   * Check if the tablet has received an explicit checkpoint - if yes, remove it from the waiting
   * list and add it to the list of completed tablets.
   * @param partition the YBPartition to obtain the Id from
   * @param snapshotCompletedTablets a set containing all the tablets for which snapshot has been completed
   * @param tabletsWaitingForCallback a set containing tablets which have completed snapshot from server but have not received the explicit checkpoint
   */
  public void doSnapshotCompletionCheck(YBPartition partition, Set<String> snapshotCompletedTablets,
                                        Set<String> tabletsWaitingForCallback, YugabyteDBOffsetContext offsetContext) throws Exception {
      if (this.tabletToExplicitCheckpoint.get(partition.getId()) == null) {
        // If we have no OpId stored in the explicit checkpoint map then that would indicate that
        // we haven't yet received any callback from Kafka even once and we should wait more.
        return;
      }

      OpId opId = OpId.from(this.tabletToExplicitCheckpoint.get(partition.getId()));
      if (isLastSnapshotRecordOfLastBatch(opId)) {
        completeSnapshot(partition, offsetContext);
        LOGGER.info("Adding tablet {} to snapshot completed list", partition.getId());
        snapshotCompletedTablets.add(partition.getId());
        tabletsWaitingForCallback.removeIf(t -> t.equals(partition.getId()));
      }
    }

  public void markSnapshotDoneOnServer(YBPartition partition, YugabyteDBOffsetContext offsetContext) throws Exception {
    OpId snapshotDoneMarker = offsetContext.snapshotDoneKeyLsn(partition);

    short retryCount = 0;
    while (retryCount <= connectorConfig.maxConnectorRetries()) {
      try {
        LOGGER.info("Marking snapshot completed on service for table {} tablet {}", partition.getTableId(), partition.getTabletId());
        // This flag is only meant for testing purposes only.
        if (FAIL_WHEN_MARKING_SNAPSHOT_DONE) {
          throw new RuntimeException(String.format("[TEST ONLY] Throwing Error explicitly while marking snpashot done for tablet: " + partition.getId()));
        }
        GetChangesResponse response =
            this.syncClient.getChangesCDCSDK(tableIdToTable.get(partition.getTableId()), connectorConfig.streamId(), 
                                             partition.getTabletId(), snapshotDoneMarker.getTerm(),
                                             snapshotDoneMarker.getIndex(), snapshotDoneMarker.getKey(), 
                                             snapshotDoneMarker.getWrite_id(), snapshotDoneMarker.getTime(),
                              false /* schema is not needed since this is a dummy call */,
                                             taskContext.shouldEnableExplicitCheckpointing() ? tabletToExplicitCheckpoint.get(partition.getId()) : null,
                                             tabletSafeTime.getOrDefault(partition.getId(), -1L));

        // Break upon successful request.
        break;
      } catch (Exception e) {
        YugabyteDBCdcErrorClassifier.throwIfFailFast(e);
        ++retryCount;

        if (retryCount > connectorConfig.maxConnectorRetries()) {
          LOGGER.error("Too many errors while trying to mark snapshot completed on service for table {} tablet {} error: ",
                       partition.getTableId(), partition.getTabletId(), e);
          throw e;
        }
        
        LOGGER.warn("Error while marking snapshot completed on service for table {} tablet {}, will attempt retry {} of {} for error {}",
                    partition.getTableId(), partition.getTabletId(), retryCount, connectorConfig.maxConnectorRetries(), e);
      }
    }

  }

  /**
   * Last snapshot record of the last snapshot batch will have a unique marker that will be used for indentification.
   * Set all the fields of the record's Checkpoint to max values and set the snapshot key to 'LAST_SNAPSHOT_RECORD'
   * @return OpId representing the last snapshot record marker
   */
  private OpId getIdentificationMarkerForLastSnapshotRecord() {
    byte[] lastSnapshotRecordKey = ByteString.copyFromUtf8(LAST_SNAPSHOT_RECORD_KEY).toByteArray();
    return new OpId(Long.MAX_VALUE, Long.MAX_VALUE, lastSnapshotRecordKey, Integer.MAX_VALUE, Long.MAX_VALUE);
  }

  private Boolean isLastSnapshotRecordOfLastBatch(OpId opid) {
    String snapshotKey = ByteString.copyFrom(opid.getKey()).toStringUtf8();
    return (opid.getTerm() == Long.MAX_VALUE) &&
            (opid.getIndex() == Long.MAX_VALUE) &&
            (opid.getWrite_id() == Integer.MAX_VALUE) &&
            (opid.getTime() == Long.MAX_VALUE) &&
            (snapshotKey.equals(LAST_SNAPSHOT_RECORD_KEY));
  }

    /**
     * For EXPLICIT checkpointing, the following code flow is used:<br><br>
     * 1. Kafka Connect invokes the callback {@code commit()} which further invokes
     * {@code commitOffset(offsets)} in the Debezium API <br><br>
     * 2. Both the streaming and snapshot change event source classes maintain a map
     * {@code tabletToExplicitCheckpoint} which stores the offsets sent by Kafka Connect. <br><br>
     * 3. So when the connector gets the acknowledgement back by saying that Kafka has received
     * records till certain offset, we update the value in {@code tabletToExplicitCheckpoint} <br><br>
     * 4. While making the next `GetChanges` call, we pass the value from the map
     * {@code tabletToExplicitCheckpoint} for the relevant tablet and hence the server then takes
     * care of updating those checkpointed values in the {@code cdc_state} table <br><br>
     * @param offset a map containing the {@link OpId} information for all the tablets
     */
    public void commitOffset(Map<String, ?> offset) {
        if (!taskContext.shouldEnableExplicitCheckpointing()) {
            return;
        }

        try {
            LOGGER.info("{} | Committing offsets on server for snapshot", taskContext.getTaskId());

            // Log the offset map periodically based on the configuration. Default is 10 minutes.
            // To change the interval, set the property "log.commit.offset.interval.ms" in the configuration.
            // Set to -1 to disable.
            if (offsetLogTimer != null && offsetLogTimer.hasElapsed()) {
                LOGGER.info("{} | Offset map:", taskContext.getTaskId());
                for (Map.Entry<String, ?> entry : offset.entrySet()) {
                    if (!entry.getKey().equals("transaction_id")) {
                        LOGGER.info("{} | Tablet: {} OpId: {}", taskContext.getTaskId(), entry.getKey(), entry.getValue());
                    }
                }
            }

            for (Map.Entry<String, ?> entry : offset.entrySet()) {
                // TODO: The transaction_id field is getting populated somewhere and see if it can
                // be removed or blocked from getting added to this map.
                if (!entry.getKey().equals("transaction_id")) {
                    LOGGER.debug("{} | Tablet: {} OpId: {}", taskContext.getTaskId(), entry.getKey(), entry.getValue());

                    // Parse the string to get the OpId object.
                    // Note that the entry.getKey() will be returning a key in the format tableId.tabletId
                    OpId tempOpId = OpId.valueOf((String) entry.getValue());
                    this.tabletToExplicitCheckpoint.put(entry.getKey(), tempOpId.toCdcSdkCheckpoint());

                    LOGGER.debug("Committed checkpoint on server for stream ID {} tablet {} with term {} index {}",
                            this.connectorConfig.streamId(), entry.getKey(), tempOpId.getTerm(), tempOpId.getIndex());
                }
            }
        } catch (Exception e) {
            LOGGER.warn("{} | Unable to update the explicit checkpoint map {}", taskContext.getTaskId(), e);
        }
    }

    /**
     * Check if the passed OpId matches the conditions which signify that the snapshot has
     * been complete.
     *
     * @param opId the {@link OpId} to check for
     * @return true if the passed {@link OpId} means snapshot is complete, false otherwise
     */
    private boolean isSnapshotCompleteMarker(OpId opId) {
        return Arrays.equals(opId.getKey(), "".getBytes()) && opId.getWrite_id() == 0
                && opId.getTime() == 0;
    }

    /**
     * Snapshot bootstrap call can be distinguished from Snapshot consumption call based
     * on the from_op_id sent in the GetChanges request. During snapshot bootstrap, from_op_id
     * is equal to {@code snapshotStartLsn} i.e term = -1, index = -1, snapshot_key = "", write_id = -1,
     * snapshot_time = 0. But during snapshot consumption, term  > 0, index > 0, write_id = -1, snapshot_time > 0.
     * Check if the tablet is in the snapshot consumption state.
     * @param partition the YBPartition to obtain the current tablet's ID in the form of TableId.TabletId
     * @param previousOffset map storing the offset (from_op_id) for a partition
     * @return true if the tablet's from_op_id is valid, false otherwise
     */
    private boolean isTabletInPreSnapshotBootstrapState(YBPartition partition, YugabyteDBOffsetContext previousOffset) {
        OpId fromOpId = previousOffset.snapshotLSN(partition);
        return fromOpId.equals(YugabyteDBOffsetContext.snapshotStartLsn());
    }

    protected Stream<TableId> getDataCollectionsToBeSnapshotted(Set<TableId> allDataCollections) {
      final Set<Pattern> snapshotAllowedDataCollections = 
          this.connectorConfig.getDataCollectionsToBeSnapshotted();
      if (snapshotAllowedDataCollections.size() == 0) {
          // If no snapshot.include.collection.list is specified then we should return all of it
          return allDataCollections.stream();
      }
      else {
          return allDataCollections.stream()
                  .filter(dataCollectionId -> snapshotAllowedDataCollections.stream()
                      .anyMatch(s -> s.matcher(dataCollectionId.schema()+"."+dataCollectionId.table())
                          .matches()));
      }
  }

    @Override
    protected SnapshottingTask getSnapshottingTask(YBPartition partition, 
                                                   YugabyteDBOffsetContext previousOffset) {
        boolean snapshotSchema = true;
        boolean snapshotData = true;

        snapshotData = snapshotter.shouldSnapshot();
        if (snapshotData) {
            LOGGER.info("According to the connector configuration data will be snapshotted");
        }
        else {
            LOGGER.info("According to the connector configuration no snapshot will be executed");
            snapshotSchema = false;
        }

        return new SnapshottingTask(snapshotSchema, snapshotData);
    }

    @Override
    protected SnapshotContext<YBPartition, YugabyteDBOffsetContext> prepare(YBPartition partition)
            throws Exception {
        return new YugabyteDBSnapshotContext(partition, connectorConfig.databaseName());
    }

    /**
     * Check on the server side if the tablet already has some checkpoint, if it does then do
     * not take a snapshot for it again since some data has already been streamed out of it
     * @param getCheckpointResponse
     */
    protected boolean hasSnapshotCompletedPreviously(GetCheckpointResponse getCheckpointResponse) {
      if (getCheckpointResponse.getSnapshotKey() != null) {
        // This indicates that snapshot key is present and the connector is either in the middle
        // of the snapshot or snapshot has just been bootstrapped and we haven't called further
        // GetChanges on the tablet.
        //
        // In either of the cases, snapshot is not complete and need to be taken.
        return false;
      }

      // If no snapshot key is present then it could be either of the two cases:
      // 1. Snapshot hasn't been initiated (so snapshot incomplete) -> indicated by invalid OpId 
      // 2. Snapshot is complete and tablet is in streaming mode -> OpId is valid
      return OpId.isValid(getCheckpointResponse.getTerm(), getCheckpointResponse.getIndex());
    }

    /**
     * @param partition the {@link YBPartition} to get the checkpoint for
     * @param fromOpId the request {@link OpId} (from_op_id)
     * @return the checkpoint which should be marked as explicit checkpoint on service
     */
    protected CdcSdkCheckpoint getExplicitCheckpoint(YBPartition partition, OpId fromOpId) {
      CdcSdkCheckpoint explicitCheckpoint = tabletToExplicitCheckpoint.get(partition.getId());

      if (isAtOrBehind(fromOpId, explicitCheckpoint)
            && !isLastSnapshotRecordOfLastBatch(OpId.from(explicitCheckpoint))) {
        if (LOGGER.isDebugEnabled()) {
            LOGGER.debug("Request OpId for partition {} ({}) is less than or equal to explicit checkpoint ({})",
              partition.getId(), fromOpId.toSerString(), explicitCheckpoint);
        }
        return fromOpId.toCdcSdkCheckpoint();
      }

      return explicitCheckpoint;
    }

    // Snapshot positions of a tablet share term, index and time and differ only by the snapshot key
    // (DocDB key order is unsigned byte order); OpId's write_id comparison cannot order them.
    static boolean isAtOrBehind(OpId fromOpId, CdcSdkCheckpoint acknowledged) {
      if (acknowledged == null) {
        return false;
      }
      boolean sameOpId = fromOpId.getTerm() == acknowledged.getTerm()
            && fromOpId.getIndex() == acknowledged.getIndex()
            && fromOpId.getTime() == acknowledged.getTime();
      if (!sameOpId) {
        return fromOpId.isLesserThanOrEqualTo(acknowledged);
      }
      byte[] fromKey = fromOpId.getKey() == null ? new byte[0] : fromOpId.getKey();
      byte[] acknowledgedKey = acknowledged.getKey() == null ? new byte[0] : acknowledged.getKey();
      return Arrays.compareUnsigned(fromKey, acknowledgedKey) <= 0;
    }

    /**
     * Note that this is only application for partitions who have sent their last record of the last
     * snapshot batch and are waiting for callbacks.
     * @param partition
     * @return true if the given partition has exceeded the timeout duration since the last GetChanges
     * call, false otherwise
     */
    protected boolean hasCallbackTimeoutExceeded(YBPartition partition) {
      return (System.currentTimeMillis() - lastGetChangesTime.get(partition.getId())
                >= connectorConfig.lastCallbackTimeoutMs());
    }

    protected Set<TableId> getAllTableIds(RelationalSnapshotChangeEventSource.RelationalSnapshotContext<YBPartition, YugabyteDBOffsetContext> ctx)
            throws Exception {
        return new HashSet<>();
    }

    protected void releaseSchemaSnapshotLocks(RelationalSnapshotChangeEventSource.RelationalSnapshotContext<YBPartition, YugabyteDBOffsetContext> snapshotContext)
            throws SQLException {
    }

    protected void determineSnapshotOffset(RelationalSnapshotChangeEventSource.RelationalSnapshotContext<YBPartition, YugabyteDBOffsetContext> ctx,
                                           YugabyteDBOffsetContext previousOffset)
            throws Exception {
        YugabyteDBOffsetContext offset = ctx.offset;
        if (offset == null) {
            ctx.offset = offset;
        }

        updateOffsetForSnapshot(offset);
    }

    private void updateOffsetForSnapshot(YugabyteDBOffsetContext offset) throws SQLException {
        final OpId xlogStart = getTransactionStartLsn();
    }

    protected void updateOffsetForPreSnapshotCatchUpStreaming(YugabyteDBOffsetContext offset) throws SQLException {
        updateOffsetForSnapshot(offset);
    }

    // TOOD:CDCSDK get the offset from YB for snapshot.
    private OpId getTransactionStartLsn() throws SQLException {
        return null;
    }

    @Override
    protected void complete(SnapshotContext<YBPartition, YugabyteDBOffsetContext> snapshotContext) {
        snapshotter.snapshotCompleted();

        // Todo Vaibhav: Close the YBClient instances now
        // See if it can be closed anywhere else for the snapshotting tasks.
    }

    /**
     * Generate a valid Postgres query string for the specified table and columns
     *
     * @param tableId the table to generate a query for
     * @return a valid query string
     */
    protected Optional<String> getSnapshotSelect(
                                                 RelationalSnapshotChangeEventSource.RelationalSnapshotContext<YBPartition, YugabyteDBOffsetContext> snapshotContext,
                                                 TableId tableId, List<String> columns) {
        return snapshotter.buildSnapshotQuery(tableId, columns);
    }

    /**
     * Mutable context which is populated in the course of snapshotting.
     */
    private static class YugabyteDBSnapshotContext extends RelationalSnapshotChangeEventSource.RelationalSnapshotContext<YBPartition, YugabyteDBOffsetContext> {

        public YugabyteDBSnapshotContext(YBPartition partition, String catalogName) throws SQLException {
            super(partition, catalogName);
        }
    }
}
