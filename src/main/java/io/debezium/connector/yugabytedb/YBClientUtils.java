package io.debezium.connector.yugabytedb;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yb.CommonTypes;
import org.yb.CommonTypes.YQLDatabase;
import org.yb.cdc.CdcService;
import org.yb.client.*;
import org.yb.cdc.CdcService.CDCRecordType;
import org.yb.cdc.CdcService.TabletCheckpointPair;
import org.yb.master.MasterDdlOuterClass;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.connector.yugabytedb.connection.OpId;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;
import io.debezium.util.Metronome;

import org.yb.master.MasterReplicationOuterClass;
import org.yb.master.MasterTypes;
import org.yb.master.MasterDdlOuterClass.ListTablesResponsePB.TableInfo;
import org.yb.master.MasterTypes.NamespaceIdentifierPB;


/**
 * Utility class to provide function to help functioning of the connector processes.
 * 
 * @author Vaibhav Kushwaha (vkushwaha@yugabyte.com)
 */
public class YBClientUtils {
  private final static Logger LOGGER = LoggerFactory.getLogger(YBClientUtils.class);

  /**
   * Cache for {@link #isYSQLStream(Configuration)} results, keyed by stream ID. A stream's query
   * language never changes, so this is safe to cache indefinitely for the connector's lifetime.
   */
  private static final ConcurrentHashMap<String, Boolean> isYSQLCache = new ConcurrentHashMap<>();

  /** A table in the include list is not a part of the stream. */
  public static class TableNotInStreamException extends DebeziumException {
    private static final long serialVersionUID = 1L;

    TableNotInStreamException(String tableName, String streamId) {
      super(String.format("The table %s is in the include list but is not a part of the stream ID %s. "
              + "Remove it from table.include.list, or create a new stream that includes it.", tableName, streamId));
    }
  }

  public static boolean isTableIncludedInStreamId(GetDBStreamInfoResponse resp, String tableId) {
    for (MasterReplicationOuterClass.GetCDCDBStreamInfoResponsePB.TableInfo tableInfo : resp.getTableInfoList()) {
        if (Objects.equals(tableId, tableInfo.getTableId().toStringUtf8())) {
            return true;
        }
    }

    // This signifies that the table ID we have provided is not a part of the stream ID
    return false;
  }

  /**
   * Throws if the table is no longer in the stream after {@code TABLE_NOT_FOUND}.
   * @param streamInfo response from {@code getDBStreamInfo}
   * @param tableId the table UUID
   * @param streamId the stream ID (for the exception message)
   * @param originalError the {@code TABLE_NOT_FOUND} error to attach as cause
   * @throws DebeziumException with {@code originalError} as cause when table is not in stream
   */
  private static void throwIfTableNotInStream(GetDBStreamInfoResponse streamInfo, String tableId,
                                              String streamId, Exception originalError) {
    if (!isTableIncludedInStreamId(streamInfo, tableId)) {
      throw new DebeziumException("Table " + tableId + " is no longer part of stream " + streamId
              + "; failing fast instead of retrying", originalError);
    }
  }

  /**
   * Get the list of all the table UUIDs to be included for streaming.
   * <p>
   * This overload fetches the DB stream info once, up front, and then delegates to
   * {@link #fetchTableList(YBClient, YugabyteDBConnectorConfig, GetDBStreamInfoResponse)}.
   * Prefer that overload directly when the caller already holds a {@link GetDBStreamInfoResponse},
   * to avoid the extra RPC.
   * @param ybClient the {@link YBClient} instance
   * @param connectorConfig connector configuration for the connector
   * @return a Set of the tableIDs
   * @throws TableNotInStreamException if an included table is not in the stream and {@code ignore.exceptions} is false
   */
  public static Set<String> fetchTableList(YBClient ybClient,
                                           YugabyteDBConnectorConfig connectorConfig) {
    try {
      GetDBStreamInfoResponse streamInfoResponse =
              ybClient.getDBStreamInfo(connectorConfig.streamId());
      return fetchTableList(ybClient, connectorConfig, streamInfoResponse);
    }
    catch (TableNotInStreamException e) {
      // Not wrapped, as in the overload this delegates to: callers tell this error apart by its type.
      throw e;
    }
    catch (Exception e) {
      // We are ultimately throwing this exception since this will be thrown while initializing
      // the connector and at this point if this exception is thrown, we should not proceed
      // forward with the connector.
      throw new DebeziumException(e);
    }
  }

  /**
   * Get the list of all the table UUIDs to be included for streaming, using a pre-fetched
   * {@link GetDBStreamInfoResponse} for the stream-membership checks. This avoids re-fetching
   * the DB stream info once per table, which is a significant cost on streams with many tables.
   * @param ybClient the {@link YBClient} instance
   * @param connectorConfig connector configuration for the connector
   * @param streamInfoResponse pre-fetched DB stream info response used for stream-membership checks
   * @return a Set of the tableIDs
   * @throws TableNotInStreamException if an included table is not in the stream and {@code ignore.exceptions} is false
   */
  public static Set<String> fetchTableList(YBClient ybClient,
                                           YugabyteDBConnectorConfig connectorConfig,
                                           GetDBStreamInfoResponse streamInfoResponse) {
    LOGGER.info("Fetching all the tables from the source");
    String dbName = connectorConfig.getJdbcConfig().getDatabase();
    
    Set<String> tableIds = new HashSet<>();
      try {
          ListTablesResponse tablesResp = ybClient.getTablesList();

          for (MasterDdlOuterClass.ListTablesResponsePB.TableInfo tableInfo : 
              tablesResp.getTableInfoList()) {
              if (tableInfo.getRelationType() == MasterTypes.RelationType.INDEX_TABLE_RELATION ||
                    tableInfo.getRelationType() == MasterTypes.RelationType.SYSTEM_TABLE_RELATION) {
                  // Ignoring the index and system tables from getting added for streaming.
                  continue;
              }

              TableId tableId;
              String fqlTableName;
              if (tableInfo.getNamespace().getDatabaseType() == CommonTypes.YQLDatabase.YQL_DATABASE_PGSQL) {
                  // Ignore the tables without a pgschema_name, these tables are the ones created with
                  // the older versions of YugabyteDB where the changes for CDCSDK were not present.
                  // For more details, visit https://github.com/yugabyte/yugabyte-db/issues/11976
                  if (tableInfo.getPgschemaName() == null || tableInfo.getPgschemaName().isEmpty()) {
                      LOGGER.warn(String.format("Ignoring the table %s.%s since it does not have"
                                      + " a pgschema_name value (possibly because it was created using an older"
                                      + " YugabyteDB version)", tableInfo.getNamespace().getName(),
                              tableInfo.getName()));
                      continue;
                  }
                  
                  // Filter out the tables that are not in the database specified in the connector 
                  // configuration
                  // TODO(#29369): Filter out tables that don't belong to the database specified
                  // in the connector config. This filtering should be done in YBClient itself.
                  if (dbName != null
                          && !dbName.equalsIgnoreCase(tableInfo.getNamespace().getName())) {
                      continue;
                  }
                  fqlTableName = tableInfo.getNamespace().getName() + "."
                                  + tableInfo.getPgschemaName() + "."
                                  + tableInfo.getName();

                  tableId = YugabyteDBSchema.createTableIdWithCatalog(
                    tableInfo.getNamespace().getName(),
                    tableInfo.getPgschemaName(),
                    tableInfo.getName());
              }
              else {
                  // Since there is no concept of schema in CQL we will be using namespaceName.tableName 
                  fqlTableName = tableInfo.getNamespace().getName() + "."
                                  + tableInfo.getName();
                  tableId = YugabyteDBSchema.parseWithKeyspace(fqlTableName, tableInfo.getNamespace().getName());
              }
              if (connectorConfig.getTableFilters().dataCollectionFilter().isIncluded(tableId)
                      && connectorConfig.databaseFilter().isIncluded(tableId)) {
                  // Throw an exception if the table in the include list is not a part of stream ID
                  if (!isTableIncludedInStreamId(streamInfoResponse, 
                                                 tableInfo.getId().toStringUtf8())) {
                      String warningMessageFormat = "The table %s is not a part of the "
                                                            + "stream ID %s. Ignoring the table.";
                      if (connectorConfig.ignoreExceptions()) {
                          LOGGER.warn(String.format(warningMessageFormat, tableId, connectorConfig.streamId()));
                          continue;
                      }
                      throw new TableNotInStreamException(tableId.toString(), connectorConfig.streamId());
                  }

                  LOGGER.info(String.format("Adding table %s for streaming (%s)", 
                                            tableInfo.getId().toStringUtf8(), fqlTableName));
                  tableIds.add(tableInfo.getId().toStringUtf8());
              }
              else {
                  LOGGER.warn("Filtering out the table {} since it was not in the include list", 
                              tableId);
              }
          }
      }
      catch (TableNotInStreamException e) {
          // Not wrapped: the connector tells this error apart from the others by its type.
          throw e;
      }
      catch (Exception e) {
          // We are ultimately throwing this exception since this will be thrown while initializing 
          // the connector and at this point if this exception is thrown, we should not proceed 
          // forward with the connector.
          throw new DebeziumException(e);
      }
      return tableIds;
  }
  
  /**
   * Helper function to get the mapped values for the table to tablet IDs. The function returns a
   * list in which each element is a pair like Pair<tableID, tabletId>
   * @param ybClient {@link YBClient} instance
   * @param tableIds set of table UUIDs for which to find the tablet UUIDs
   * @param dbStreamId the stream ID for which we need to read the tablets
   * @return a list containing the pairs where tableID is mapped to tabletIDs
   */
  public static List<Pair<String, String>> getTabletListMappedToTableIds(YBClient ybClient, 
                                                                         Set<String> tableIds,
                                                                         String dbStreamId) {
    List<Pair<String, String>> tableToTabletIds = new ArrayList<>();
    try {
      for (String tableId : tableIds) {
          YBTable table = ybClient.openTableByUUID(tableId);
          GetTabletListToPollForCDCResponse resp = ybClient.getTabletListToPollForCdc(
              table, dbStreamId, tableId);
          for (TabletCheckpointPair pair : resp.getTabletCheckpointPairList()) {
            tableToTabletIds.add(
                new ImmutablePair<String,String>(
                  tableId, pair.getTabletLocations().getTableId().toStringUtf8()));
          }
      }
      Collections.sort(tableToTabletIds, (a, b) -> a.getRight().compareTo(b.getRight()));
    }
    catch (Exception e) {
        LOGGER.error("Error while fetching all the tablets", e);
        throw new DebeziumException(e);
    }

    return tableToTabletIds;
  }

  /**
   * Helper function to set the checkpoint on YugabyteDB server side
   * @param ybClient {@link YBClient} instance
   * @param streamId DB stream ID
   * @param tableId table UUID
   * @param tabletId tablet UUID
   * @param term term of the checkpoint
   * @param index index of the checkpoint
   * @param initialCheckpoint flag to indicate whether to start retaining intents
   * @param bootstrap flag to indicate whether to bootstrap the tablet
   * @param cdcsdkSafeTime the safe time to set
   * @throws Exception if things go wrong
   */
  public static void setCheckpoint(YBClient ybClient, String streamId, String tableId, 
                                   String tabletId, long term, long index, 
                                   boolean initialCheckpoint, boolean bootstrap,
                                   long cdcsdkSafeTime) throws Exception {
    String logFormatString = "Connector setting checkpoint for tablet {} with streamId {} - " 
                             + "term: {} index: {} initialCheckpoint: {} bootstrap: {} "
                             + "cdcsdkSafeTime: {}";
    LOGGER.debug(logFormatString, tabletId, streamId, term, index, initialCheckpoint, bootstrap,
                 cdcsdkSafeTime);
    ybClient.commitCheckpoint(ybClient.openTableByUUID(tableId), streamId, tabletId, term,
                             index, initialCheckpoint, bootstrap, cdcsdkSafeTime);
  }

    public static void setCheckpoint(YBClient ybClient, String streamId, String tableId,
                                     String tabletId, long term, long index,
                                     boolean initialCheckpoint, boolean bootstrap) throws Exception {
        String logFormatString = "Connector setting checkpoint for tablet {} with streamId {} - "
                + "term: {} index: {} initialCheckpoint: {} bootstrap: {}";
        LOGGER.debug(logFormatString, tabletId, streamId, term, index, initialCheckpoint, bootstrap);
        ybClient.bootstrapTablet(ybClient.openTableByUUID(tableId), streamId, tabletId, term,
                index, initialCheckpoint, bootstrap);
    }

  /**
   * Helper function to get the Debezium style TableId of a table from table UUID
   * @param ybClient the {@link YBClient} instance
   * @param table the {@link YBTable} instance
   * @return the {@link TableId}
   * @throws Exception if a {@link YBTable} cannot be opened by the client
   */
  public static TableId getTableIdFromYbTable(YBClient ybClient, YBTable table) throws Exception {
    ListTablesResponse resp = ybClient.getTablesList(table.getName());
    for (TableInfo tInfo : resp.getTableInfoList()) {
      if (tInfo.getName().equals(table.getName()) && tInfo.getNamespace().getName().equals(table.getKeyspace())) {
        return new TableId(tInfo.getNamespace().getName(), tInfo.getPgschemaName(), tInfo.getName());
      }
    }

    return null;
  }

  /**
   * Get a {@link YBClient} instance to perform client operations on YugabyteDB server
   * @param connectorConfig configuration for the connector
   * @return a YBClient instance
   */
  public static YBClient getYbClient(YugabyteDBConnectorConfig connectorConfig) {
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
    return new YBClient(asyncClient);
  }

  /**
   * Get a {@link YBClient} instance to perform client operations on YugabyteDB server for initializing {@link YugabyteDBConnectorConfig}
   * @param config configuration for the connector
   * @return a YBClient instance
   */
  public static YBClient getYbClient(Configuration config) {
    AsyncYBClient asyncClient = new AsyncYBClient.AsyncYBClientBuilder(config.getString(YugabyteDBConnectorConfig.MASTER_ADDRESSES))
                                  .defaultAdminOperationTimeoutMs(config.getLong(YugabyteDBConnectorConfig.ADMIN_OPERATION_TIMEOUT_MS))
                                  .defaultOperationTimeoutMs(config.getLong(YugabyteDBConnectorConfig.OPERATION_TIMEOUT_MS))
                                  .defaultSocketReadTimeoutMs(config.getLong(YugabyteDBConnectorConfig.SOCKET_READ_TIMEOUT_MS))
                                  .numTablets(config.getInteger(YugabyteDBConnectorConfig.MAX_NUM_TABLETS))
                                  .sslCertFile(config.getString(YugabyteDBConnectorConfig.SSL_ROOT_CERT))
                                  .sslClientCertFiles(config.getString(YugabyteDBConnectorConfig.SSL_CLIENT_CERT), config.getString(YugabyteDBConnectorConfig.SSL_CLIENT_KEY))
                                  .build();
    return new YBClient(asyncClient);
  }

  // The response has one pair per cdc_state row of the tablet. On a colocated tablet the first one is the
  // tablet's streaming row (tablet_id, stream_id): cdc_state sorts it before the tables' snapshot rows
  // (tablet_id, stream_id_table_id), and the server keeps that order. No field in the pair marks it.
  public static OpId getOpIdFromGetTabletListResponse(GetTabletListToPollForCDCResponse resp, String tabletId) {
    List<TabletCheckpointPair> tabletCheckpointPairs = resp.getTabletCheckpointPairList();
    for (TabletCheckpointPair p : tabletCheckpointPairs) {
      if (p.getTabletLocations().getTabletId().toStringUtf8().equals(tabletId)) {
        return new OpId((long) p.getCdcSdkCheckpoint().getTerm(),
                        (long) p.getCdcSdkCheckpoint().getIndex(),
                        p.getCdcSdkCheckpoint().getKey().toByteArray(),
                        p.getCdcSdkCheckpoint().getWriteId(),
                        p.getCdcSdkCheckpoint().getSnapshotTime());
      }
    }

    // Return null if no match is found, ideally this shouldn't happen in any case
    return null;
  }

    /**
     * Get the {@link CDCStreamInfo} object for the specified configuration. Note that the connector
     * configuration is just used to extract the stream ID as well as building the YBClient.
     * @param connectorConfig the connector configuration
     * @return a {@link CDCStreamInfo} object having metadata about the stream ID
     * @throws Exception
     */
  public static CDCStreamInfo getStreamInfo(YugabyteDBConnectorConfig connectorConfig)
          throws Exception{
      ListCDCStreamsResponse resp = null;
      try (YBClient ybClient = getYbClient(connectorConfig)) {
          GetDBStreamInfoResponse getDBStreamInfoResponse =
                  ybClient.getDBStreamInfo(connectorConfig.streamId());

          // We just need to pass one table ID to get the RPC request going, for now, taking the first
          // table ID in the list.
          //
          // Note that we need to pass one table ID to the ListCDCStreamsRequest RPC call.
          Objects.requireNonNull(getDBStreamInfoResponse.getTableInfoList().get(0));
          resp = ybClient.listCDCStreams(
                          getDBStreamInfoResponse.getTableInfoList().get(0).getTableId().toStringUtf8(),
                          getDBStreamInfoResponse.getNamespaceId(), null);
      } catch (Exception e) {
          LOGGER.warn("Exception while making RPC calls to server", e);
      }

      Objects.requireNonNull(resp);
      for (CDCStreamInfo streamInfo : resp.getStreams()) {
          if (streamInfo.getStreamId().equals(connectorConfig.streamId())) {
              return streamInfo;
          }
      }

      return null;
  }

  /**
   * Check whether the passed stream ID in the connector configuration has before image enabled.
   * This overload fetches the stream info internally (an RPC). Prefer
   * {@link #isBeforeImageEnabled(CDCStreamInfo)} when the caller already holds a
   * {@link CDCStreamInfo}, so the stream info is fetched only once.
   * @param connectorConfig the configuration properties for the connector
   * @return true if before image is enabled, false otherwise
   * @throws Exception if API cannot get the DB stream Info or if it cannot list the CDC streams.
   */
  public static boolean isBeforeImageEnabled(YugabyteDBConnectorConfig connectorConfig)
      throws Exception {
    return isBeforeImageEnabled(getStreamInfo(connectorConfig));
  }

  /**
   * Check whether the given CDC stream has before image enabled.
   * @param cdcStreamInfo the pre-fetched stream info (may be null)
   * @return true if before image is enabled, false otherwise
   */
  public static boolean isBeforeImageEnabled(CDCStreamInfo cdcStreamInfo) {
    // If streamInfo is null, it would mean that either there are no tables configured with the
    // given stream ID.
    if (cdcStreamInfo == null) {
      LOGGER.warn("The configured stream ID is not found in the list stream response");
      return false;
    }

    String recordType = cdcStreamInfo.getOptions().get("record_type");
    if (recordType == null) {
      // If the record_type option is not found, it means that the stream is configured with a slot + publication path.
      // In this case, we return true to indicate that before image is enabled.
      LOGGER.info("record_type option not found in stream options, the stream is likely configured"
          + " via slot + publication path; returning before_image as enabled (true)");
      return true;
    }

    return recordType.equals(CDCRecordType.ALL.name())
           || recordType.equals(CDCRecordType.MODIFIED_COLUMNS_OLD_AND_NEW_IMAGES.name())
           || recordType.equals(CDCRecordType.PG_FULL.name())
           || recordType.equals(CDCRecordType.PG_CHANGE_OLD_NEW.name());
  }

  /**
   * Check whether the stream has EXPLICIT checkpointing enabled.
   * This overload fetches the stream info internally (an RPC). Prefer
   * {@link #isExplicitCheckpointingEnabled(CDCStreamInfo)} when the caller already holds a
   * {@link CDCStreamInfo}, so the stream info is fetched only once.
   * @param connectorConfig the connector configuration
   * @return true if stream has EXPLICIT checkpointing enabled, false otherwise
   * @throws Exception
   */
  public static boolean isExplicitCheckpointingEnabled(YugabyteDBConnectorConfig connectorConfig)
          throws Exception {
      return isExplicitCheckpointingEnabled(getStreamInfo(connectorConfig));
  }

  /**
   * Check whether the given CDC stream has EXPLICIT checkpointing enabled.
   * @param cdcStreamInfo the pre-fetched stream info
   * @return true if stream has EXPLICIT checkpointing enabled, false otherwise
   */
  public static boolean isExplicitCheckpointingEnabled(CDCStreamInfo cdcStreamInfo) {
      Objects.requireNonNull(cdcStreamInfo);

      return cdcStreamInfo.getOptions().get("checkpoint_type")
              .equals(CdcService.CDCCheckpointType.EXPLICIT.name());
  }

  public static Boolean isYSQLStream(Configuration configuration) {
    final String streamId = configuration.getString(YugabyteDBConnectorConfig.STREAM_ID);

    // A null or empty stream ID is a legitimate config shape (e.g. slot + publication path, see
    // shouldUsePublication()). ConcurrentHashMap forbids null keys, so don't attempt to cache it;
    // fall through to the RPC path, which preserves the original diagnostics
    // ("Could not get Stream info for null ...") instead of surfacing a bare NPE from the map.
    if (streamId == null || streamId.isEmpty()) {
      return computeIsYSQLStream(configuration, streamId);
    }

    // A stream's query language never changes, so cache the result keyed by stream ID.
    // computeIfAbsent ensures that concurrent task startups don't each issue the RPC.
    return isYSQLCache.computeIfAbsent(streamId, id -> computeIsYSQLStream(configuration, id));
  }

  private static Boolean computeIsYSQLStream(Configuration configuration, String streamId) {
    GetDBStreamInfoResponse cdcStreamInfo = null;
    ListNamespacesResponse resp = null;

    try (YBClient ybClient = getYbClient(configuration)) {
      cdcStreamInfo = ybClient.getDBStreamInfo(streamId);
      resp = ybClient.getNamespacesList();
    } catch (Exception e) {
      LOGGER.error("Could not get Stream info for {} due to error : {}", streamId, e.getMessage());
    }
    Objects.requireNonNull(cdcStreamInfo);
    Objects.requireNonNull(resp);

    YQLDatabase dbType = null;

    for (NamespaceIdentifierPB namespace : resp.getNamespacesList()) {
      String dbId = namespace.getId().toStringUtf8();
      if (dbId.equals(cdcStreamInfo.getNamespaceId())) {
        dbType = namespace.getDatabaseType();
        break;
      }
    }

    Objects.requireNonNull(dbType);

    if (dbType.equals(YQLDatabase.YQL_DATABASE_PGSQL)) {
      LOGGER.info("Query Language used for tables is ysql");
      return true;
    } else {
      LOGGER.info("Query Language used for tables is ycql");
      return false;
    }
  }

  /**
   * Call getTabletListToPollForCDC rpc with retries.
   * <p>
   * The first attempt reuses the caller-provided {@link YBClient} (whose lifecycle the caller
   * manages), so the common no-failure path costs no extra client construction or TLS handshake.
   * Every retry opens a fresh client for that attempt: a fresh client re-resolves the master
   * leader and re-establishes the connection, which lets the retry loop recover from a dead
   * connection or a master leader change rather than retrying on a possibly-broken client.
   * Every call site already holds a client from the preceding {@code openTableByUUID} call, so
   * there is no overload that constructs one internally.
   * @param ybClient an existing client used for the first attempt (caller manages its lifecycle)
   * @param table the {@link YBTable} instance of the table
   * @param tableId the UUID of the table for which we need the tablets to poll for
   * @param connectorConfig the configs used by the connector
   * @return an RPC response containing the list of tablets to poll for
   * @throws DebeziumException immediately, without retrying, on {@code TABLE_NOT_FOUND} when
   *         {@code getDBStreamInfo} no longer lists the table in the stream
   * @throws Exception immediately when {@link YugabyteDBCdcErrorClassifier#throwIfFailFast(Exception)} classifies
   *         the error as non-retriable; otherwise after exhausting
   *         {@link YugabyteDBConnectorConfig#maxConnectorRetries()} retries for transient failures
   */
  public static GetTabletListToPollForCDCResponse getTabletListToPollForCDCWithRetry(
      YBClient ybClient, YBTable table, String tableId,
      YugabyteDBConnectorConfig connectorConfig) throws Exception {
    int retryCount = 0;
    Exception exception = null;
    GetTabletListToPollForCDCResponse resp = null;

    while (retryCount <= connectorConfig.maxConnectorRetries()) {
      try {
        if (retryCount == 0) {
          // First attempt: reuse the caller's (presumed healthy) client.
          resp = getTabletListToPollForCdc(ybClient, table, tableId, connectorConfig);
        } else {
          // Retry: the caller's client may be the thing that is broken, so use a fresh one.
          try (YBClient freshClient = getYbClient(connectorConfig)) {
            resp = getTabletListToPollForCdc(freshClient, table, tableId, connectorConfig);
          }
        }

        return resp;
      } catch (Exception e) {
        YugabyteDBCdcErrorClassifier.throwIfFailFast(e);

        // On TABLE_NOT_FOUND (table not in the stream's list): re-check via master getDBStreamInfo
        // and fail fast if the table is absent. Defensive: it reads the same list the tserver
        // used, so today it always agrees with TABLE_NOT_FOUND.
        CDCErrorException cdcEx = YugabyteDBCdcErrorClassifier.findCdcError(e);
        if (cdcEx != null
                && cdcEx.getCDCError().getCode() == CdcService.CDCErrorPB.Code.TABLE_NOT_FOUND) {
          try {
            if (retryCount == 0) {
              throwIfTableNotInStream(ybClient.getDBStreamInfo(connectorConfig.streamId()),
                      tableId, connectorConfig.streamId(), e);
            } else {
              try (YBClient checkClient = getYbClient(connectorConfig)) {
                throwIfTableNotInStream(checkClient.getDBStreamInfo(connectorConfig.streamId()),
                        tableId, connectorConfig.streamId(), e);
              }
            }
          } catch (DebeziumException de) {
            throw de;  // our own permanent error — propagate immediately
          } catch (Exception streamInfoError) {
            // If getDBStreamInfo itself fails with a permanent error (e.g. OBJECT_NOT_FOUND —
            // stream deleted), propagate immediately rather than retrying.
            YugabyteDBCdcErrorClassifier.throwIfFailFast(streamInfoError);
            // getDBStreamInfo failed transiently (network blip, leader change, etc.);
            // fall through to tablet-list retry handling; may throw if the retry budget is exhausted.
            LOGGER.warn("getDBStreamInfo check after TABLE_NOT_FOUND failed; "
                    + "falling through to tablet-list retry handling (may throw if retries are exhausted). "
                    + "Cause: {}", streamInfoError.getMessage());
          }
        }

        retryCount++;
        exception = e;
        if (retryCount > connectorConfig.maxConnectorRetries()) {
          LOGGER.error("Too many errors while trying to get the tablet list to poll, all the {} retries failed ", connectorConfig.maxConnectorRetries());
          throw e;
        }

        LOGGER.warn("Error while trying to get the tablet list to poll for CDC; will attempt retry {} of {} after {} milli-seconds. Exception: {}",
                             retryCount, connectorConfig.maxConnectorRetries(), connectorConfig.connectorRetryDelayMs(), e);

        try {
          final Metronome retryMetronome = Metronome.parker(Duration.ofMillis(connectorConfig.connectorRetryDelayMs()), Clock.SYSTEM);
          retryMetronome.pause();
        } catch (InterruptedException ie) {
          LOGGER.warn("Connector retry sleep interrupted by exception: {}", ie);
          Thread.currentThread().interrupt();
        }
      }
    }

    if (exception != null) {
      throw exception;
    }

    return resp;
  }

  /**
   * Single getTabletListToPollForCDC rpc attempt on the given client; treats an empty tablet
   * list as a failure so the caller's retry loop handles it like any other error.
   */
  private static GetTabletListToPollForCDCResponse getTabletListToPollForCdc(
      YBClient client, YBTable table, String tableId,
      YugabyteDBConnectorConfig connectorConfig) throws Exception {
    GetTabletListToPollForCDCResponse resp =
        client.getTabletListToPollForCdc(table, connectorConfig.streamId(), tableId);

    if (resp.getTabletCheckpointPairListSize() == 0) {
      throw new RuntimeException("Received an empty tablet list for table " + tableId);
    }

    return resp;
  }

  /**
   * Get the checkpoint for given {@link YBTable} and tabletID
   * @param connectorConfig connector configuration object
   * @param ybClient the {@link YBClient} instance
   * @param ybTable the {@link YBTable} object
   * @param tabletId UUID of the tablet
   * @throws Exception if the RPC hits any error
   */
  public static GetCheckpointResponse getCheckpointWithRetry(YugabyteDBConnectorConfig connectorConfig,
                                                             YBClient ybClient, YBTable ybTable,
                                                             String tabletId) throws Exception {
    short retryCount = 0;
    while (retryCount <= connectorConfig.maxConnectorRetries()) {
      try {
        return ybClient.getCheckpoint(ybTable, connectorConfig.streamId(), tabletId);
      } catch (Exception e) {
        YugabyteDBCdcErrorClassifier.throwIfFailFast(e);
        ++retryCount;

        if (retryCount > connectorConfig.maxConnectorRetries()) {
          LOGGER.error("Too many errors while trying to get checkpoint for tablet {}, "
                         + "all {} retries failed.", tabletId, connectorConfig.maxConnectorRetries());

          throw e;
        }

        LOGGER.warn("Error while trying to get the checkpoint for tablet {}; will attempt "
                      + "retry {} of {} after {} milli-seconds. Exception message: {}",
          tabletId, retryCount,
          connectorConfig.maxConnectorRetries(),
          connectorConfig.connectorRetryDelayMs(), e.getMessage());
        LOGGER.debug("Stacktrace: ", e);

        try {
          final Metronome retryMetronome =
            Metronome.parker(Duration.ofMillis(connectorConfig.connectorRetryDelayMs()), Clock.SYSTEM);
          retryMetronome.pause();
        } catch (InterruptedException ie) {
          LOGGER.warn("Connector retry sleep interrupted by exception:", ie);
          Thread.currentThread().interrupt();
        }
      }
    }

    // In ideal scenarios, this code will never be hit.
    LOGGER.warn("Returning null as checkpoint (should never happen, check code)");
    return null;
  }
}
