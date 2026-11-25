/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.yugabytedb.autoscale;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.connector.ConnectorContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yb.Opid.OpIdPB;
import org.yb.cdc.CdcService.TabletCheckpointPair;
import org.yb.client.GetLatestEntryOpIdResponse;
import org.yb.client.GetTabletListToPollForCDCResponse;
import org.yb.client.LocatedTablet;
import org.yb.client.YBClient;
import org.yb.client.YBTable;

import com.google.common.net.HostAndPort;

import io.debezium.connector.yugabytedb.YBClientUtils;
import io.debezium.connector.yugabytedb.YugabyteDBConnectorConfig;

/**
 * Runs in the connector (not the tasks). Every interval it reads, from the master and tservers, the
 * tablets of the stream with their latest WAL index and stored CDC checkpoint, asks
 * {@link TaskAutoscalePolicy} whether the task count or tablet placement should change, and if so
 * asks Kafka Connect to reconfigure the tasks. Tasks are restarted by Kafka Connect exactly as for a
 * {@code tasks.max} change.
 */
public class TaskAutoscaler extends Thread {

    private static final Logger LOGGER = LoggerFactory.getLogger(TaskAutoscaler.class);

    private final YugabyteDBConnectorConfig config;
    private final ConnectorContext context;
    // Null until the first taskConfigs resolves the tables, so start() makes no master calls.
    private volatile List<String> tableIds;
    private volatile TaskAutoscalePolicy policy;
    private final long intervalMs;
    private final long startupSampleMs;
    private final CountDownLatch initialized = new CountDownLatch(1);
    private final long createdAtNanos = System.nanoTime();
    private final CountDownLatch shutdown = new CountDownLatch(1);
    private static final int STARTUP_ATTEMPTS = 6;
    // Long enough for a restart or a short pause; short enough that a connector returning from another worker,
    // where it may have rescaled, rebuilds from current rates instead of resuming an old plan.
    private static final long RETAIN_NANOS = TimeUnit.MINUTES.toNanos(5);
    // A connector instance restarted on the same worker (REST restart, pause and resume, a rebalance that keeps
    // it here) resumes the previous instance's plan, so its task configs come out unchanged and Kafka Connect
    // doesn't restart the tasks. On another worker the plan is rebuilt from samples.
    private static final Map<String, Retained> RETAINED = new ConcurrentHashMap<>();
    // The newest instance per connector. Connect may start the next instance before an old thread has exited;
    // only the newest stores, so a slow old thread can't overwrite a newer instance's state.
    private static final Map<String, TaskAutoscaler> LATEST = new ConcurrentHashMap<>();

    private static final class Retained {
        final TaskAutoscalePolicy.Settings settings;
        final String source;
        final TaskAutoscalePolicy policy;
        final TaskAutoscalePolicy.Plan plan;
        final long storedAtNanos = System.nanoTime();

        Retained(TaskAutoscalePolicy.Settings settings, String source, TaskAutoscalePolicy policy, TaskAutoscalePolicy.Plan plan) {
            this.settings = settings;
            this.source = source;
            this.policy = policy;
            this.plan = plan;
        }
    }

    private volatile TaskAutoscalePolicy.Plan plan;
    // Guards consumed, taskConfigsWaiting and requested: taskConfigs and the sampling thread both read and set them.
    private final Object planLock = new Object();
    private TaskAutoscalePolicy.Plan consumed;
    private boolean taskConfigsWaiting;
    private TaskAutoscalePolicy.Plan requested;
    private volatile Applied applied;

    /** The task count taskConfigs actually ran for a plan; it can differ from the plan's (tablet cap, tasks.max). */
    private static final class Applied {
        final TaskAutoscalePolicy.Plan plan;
        final int taskCount;

        Applied(TaskAutoscalePolicy.Plan plan, int taskCount) {
            this.plan = plan;
            this.taskCount = taskCount;
        }
    }

    // Sampling thread only.
    private final Map<String, YBTable> openTables = new HashMap<>();
    private final TableFailures tableFailures = new TableFailures();
    private List<String> sampledTableIds;
    private static final long TABLES_WAIT_MS = 200;
    private volatile boolean unavailable;
    private int attemptsWithoutPlan;

    private final String connectorName;
    private final TaskAutoscalePolicy.Settings settings;

    public TaskAutoscaler(String connectorName, YugabyteDBConnectorConfig config, ConnectorContext context, List<String> tableIds,
                          TaskAutoscalePolicy.Settings settings, long intervalMs, long startupSampleMs) {
        super("yb-task-autoscaler-" + connectorName);
        this.connectorName = connectorName;
        setDaemon(true);
        this.config = config;
        this.context = context;
        this.settings = settings;
        this.policy = new TaskAutoscalePolicy(settings, () -> ThreadLocalRandom.current().nextDouble());
        LATEST.put(connectorName, this);
        this.intervalMs = intervalMs;
        this.startupSampleMs = startupSampleMs;
        if (tableIds != null) {
            setTableIds(tableIds);
        }
    }

    /**
     * The plan to build task configs from. Only the first call waits for a first plan, until {@code timeoutMs}
     * after this autoscaler was created; later calls return at once. taskConfigs runs on the herder thread, one
     * connector at a time, so counting from creation lets the waits of connectors started together overlap. A plan
     * that arrives later requests a reconfiguration itself.
     */
    public TaskAutoscalePolicy.Plan plan(long timeoutMs) {
        synchronized (planLock) {
            taskConfigsWaiting = true;
        }
        try {
            long remainingMs = timeoutMs - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - createdAtNanos);
            initialized.await(Math.max(0, remainingMs), TimeUnit.MILLISECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        finally {
            initialized.countDown();
        }
        synchronized (planLock) {
            consumed = plan;
            taskConfigsWaiting = false;
            return consumed;
        }
    }

    /** Called by taskConfigs with the task count it built for {@code plan}, so the policy measures against it. */
    public void applied(TaskAutoscalePolicy.Plan plan, int taskCount) {
        if (plan != null) {
            applied = new Applied(plan, taskCount);
        }
    }

    /**
     * Tables to sample; taskConfigs sets them each time it resolves them. The first call also resumes a plan the
     * previous instance of this connector left on this worker, if it read the same stream and tables.
     */
    public void setTableIds(Collection<String> tableIds) {
        List<String> tables = new ArrayList<>(tableIds);
        if (this.tableIds == null) {
            Retained r = RETAINED.remove(connectorName);
            if (r != null && r.settings.equals(settings) && r.source.equals(source(tables))
                    && System.nanoTime() - r.storedAtNanos < RETAIN_NANOS) {
                r.policy.resumed(TimeUnit.NANOSECONDS.toMillis(System.nanoTime()));
                policy = r.policy;
                plan = r.plan;
                initialized.countDown();
                LOGGER.info("Task autoscaler [{}]: resuming the previous instance's plan, {}", connectorName, r.plan);
            }
        }
        this.tableIds = tables;
    }

    /** True once sampling has failed to produce a plan for a while, or the thread has stopped. */
    public boolean unavailable() {
        return unavailable;
    }

    public void shutdown() {
        shutdown.countDown();
    }

    // The tasks already run the count taskConfigs uses without a plan, so nothing is reconfigured.
    private void markUnavailable(String why) {
        if (unavailable) {
            return;
        }
        unavailable = true;
        LOGGER.warn("Task autoscaler [{}]: {}; keeping the tablet cap's minimum task count until a plan arrives", connectorName, why);
    }

    @Override
    public void run() {
        try (YBClient client = YBClientUtils.getYbClient(config)) {
            Sample previous = null;
            long previousAt = 0;
            long wait = 0;
            while (!shutdown.await(wait, TimeUnit.MILLISECONDS)) {
                if (tableIds == null) {
                    wait = TABLES_WAIT_MS;
                    continue;
                }
                try {
                    Sample latest = sample(client);
                    // Timestamp after sample(): the WAL indexes it reads last are what the rate is measured from.
                    long now = TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
                    Applied a = applied;
                    if (a != null && a.plan == policy.current()) {
                        policy.running(a.taskCount);
                    }
                    // A sample missing a tablet (no leader, a failing table) would read as a rate and backlog jump.
                    if (previous != null && previous.complete && latest.complete) {
                        TaskAutoscalePolicy.Evaluation e = policy.evaluate(previous.tablets, latest.tablets, now - previousAt, now);
                        LOGGER.info("Task autoscaler [{}]: desired {} task(s), {} ops/s, backlog {} ops{}; current {}",
                                connectorName, e.desiredTasks, Math.round(e.opsPerSecond), e.backlogOps, e.lagging ? " (behind)" : "",
                                policy.current());
                        if (e.apply != null) {
                            plan = e.apply;
                            unavailable = false;
                            initialized.countDown();
                        }
                        // Ask again for any plan task configs haven't been built from, including a first plan
                        // that arrived after taskConfigs stopped waiting for it.
                        TaskAutoscalePolicy.Plan p = plan;
                        boolean request;
                        synchronized (planLock) {
                            request = p != null && p != consumed && p != requested && !taskConfigsWaiting && shutdown.getCount() > 0;
                            if (request) {
                                requested = p;
                            }
                        }
                        if (request) {
                            LOGGER.info("Task autoscaler [{}]: reconfiguring tasks, {}", connectorName, p);
                            context.requestTaskReconfiguration();
                        }
                    }
                    previous = latest;
                    previousAt = now;
                }
                catch (Exception e) {
                    if (shutdown.getCount() == 0) {
                        break;
                    }
                    LOGGER.warn("Task autoscaler [{}]: evaluation failed; keeping the current plan", connectorName, e);
                }
                if (plan == null && ++attemptsWithoutPlan >= STARTUP_ATTEMPTS) {
                    markUnavailable("no plan after " + attemptsWithoutPlan + " samples");
                }
                wait = plan == null ? startupSampleMs : intervalMs;
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        catch (Exception e) {
            LOGGER.error("Task autoscaler [{}] stopped", connectorName, e);
        }
        finally {
            if (plan == null && shutdown.getCount() > 0) {
                markUnavailable("stopped");
            }
            // Atomic with the newest-instance check: a new instance's LATEST.put waits for this, then finds the state.
            LATEST.computeIfPresent(connectorName, (name, newest) -> {
                if (newest != this) {
                    return newest;
                }
                if (shutdown.getCount() == 0 && plan != null && plan == policy.current()) {
                    long now = System.nanoTime();
                    RETAINED.values().removeIf(r -> now - r.storedAtNanos >= RETAIN_NANOS);
                    RETAINED.put(name, new Retained(settings, source(tableIds), policy, plan));
                }
                return null;
            });
            initialized.countDown();
        }
    }

    /** The stream and its current tables: a resumed policy's backlog and rate history only fit the same source. */
    private String source(Collection<String> tables) {
        return config.streamId() + "|" + String.join(",", new TreeSet<>(tables));
    }

    /** One reading of the stream's tablets; incomplete when a tablet had to be left out of it. */
    private static final class Sample {
        final List<TaskAutoscalePolicy.TabletSample> tablets;
        final boolean complete;

        Sample(List<TaskAutoscalePolicy.TabletSample> tablets, boolean complete) {
            this.tablets = tablets;
            this.complete = complete;
        }
    }

    private Sample sample(YBClient client) throws Exception {
        List<String> tables = tableIds;
        if (tables != sampledTableIds) {
            // Rebuilt task configs: the table list is current again, so excluded tables get another chance.
            sampledTableIds = tables;
            tableFailures.reset();
            openTables.keySet().retainAll(tables);
        }
        boolean complete = true;
        Map<String, Long> checkpoints = new HashMap<>();
        // A colocated tablet belongs to every table on it; sample it once.
        Map<HostAndPort, Set<String>> byLeader = new LinkedHashMap<>();
        Set<String> seen = new HashSet<>();
        for (String tableId : tables) {
            if (tableFailures.excluded(tableId)) {
                continue;
            }
            List<LocatedTablet> locations;
            Map<String, Long> tableCheckpoints = new HashMap<>();
            try {
                YBTable table = openTables.get(tableId);
                if (table == null) {
                    table = client.openTableByUUID(tableId);
                    openTables.put(tableId, table);
                }
                // One attempt: the next interval is the retry.
                GetTabletListToPollForCDCResponse resp = client.getTabletListToPollForCdc(table, config.streamId(), tableId);
                if (resp.getTabletCheckpointPairListSize() == 0) {
                    throw new IllegalStateException("empty tablet list");
                }
                for (TabletCheckpointPair pair : resp.getTabletCheckpointPairList()) {
                    tableCheckpoints.put(pair.getTabletLocations().getTabletId().toStringUtf8(), pair.getCdcSdkCheckpoint().getIndex());
                }
                locations = table.getTabletsLocations(config.adminOperationTimeoutMs());
                tableFailures.succeeded(tableId);
            }
            catch (Exception e) {
                openTables.remove(tableId);
                if (tableFailures.failed(tableId)) {
                    LOGGER.warn("Task autoscaler [{}]: leaving out table {} after {} failed samples, until task configs "
                            + "are rebuilt", connectorName, tableId, TableFailures.EXCLUDE_AFTER, e);
                }
                else {
                    complete = false;
                    LOGGER.info("Task autoscaler [{}]: could not sample table {} ({}); skipping it this time", connectorName, tableId, e.toString());
                }
                continue;
            }
            checkpoints.putAll(tableCheckpoints);
            for (LocatedTablet t : locations) {
                String tabletId = new String(t.getTabletId());
                if (!tableCheckpoints.containsKey(tabletId) || !seen.add(tabletId)) {
                    continue;
                }
                // A follower's index can lag the leader's; the next reading from the leader would look like a burst.
                LocatedTablet.Replica leader = t.getLeaderReplica();
                if (leader == null) {
                    complete = false;
                    continue;
                }
                byLeader.computeIfAbsent(HostAndPort.fromParts(leader.getRpcHost(), leader.getRpcPort()), k -> new LinkedHashSet<>())
                        .add(tabletId);
            }
        }
        List<TaskAutoscalePolicy.TabletSample> samples = new ArrayList<>();
        for (Map.Entry<HostAndPort, Set<String>> e : byLeader.entrySet()) {
            List<String> tablets = new ArrayList<>(e.getValue());
            GetLatestEntryOpIdResponse resp = client.getLatestEntryOpIds(e.getKey(), tablets);
            List<OpIdPB> ops = resp.getOpIds();
            // A partial sample would read as a backlog jump on the next one, so drop the whole evaluation.
            if (resp.hasError() || ops.size() != tablets.size()) {
                throw new IllegalStateException("GetLatestEntryOpIds from " + e.getKey() + " returned " + ops.size() + " of "
                        + tablets.size() + " tablets" + (resp.hasError() ? ": " + resp.getError() : ""));
            }
            for (int i = 0; i < tablets.size(); i++) {
                String tabletId = tablets.get(i);
                samples.add(new TaskAutoscalePolicy.TabletSample(tabletId, ops.get(i).getIndex(), checkpoints.get(tabletId)));
            }
        }
        return new Sample(samples, complete);
    }
}
