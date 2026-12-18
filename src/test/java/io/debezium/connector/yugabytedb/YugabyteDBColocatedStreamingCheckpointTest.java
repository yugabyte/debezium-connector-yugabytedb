package io.debezium.connector.yugabytedb;

import static io.debezium.connector.yugabytedb.YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint;
import static io.debezium.connector.yugabytedb.YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import io.debezium.connector.yugabytedb.connection.OpId;

/**
 * Unit tests for how a colocated table's snapshot is compared with the tablet's streaming checkpoint.
 * They do not start YugabyteDB or the connector.
 */
public class YugabyteDBColocatedStreamingCheckpointTest {
    private static final byte[] NONE = new byte[0];
    private static final byte[] KEY = {71, 18, 16, 72};

    private static OpId checkpoint(long term, long index, long time) {
        return new OpId(term, index, NONE, -1, time);
    }

    @Test
    public void verifyColocatedSnapshotBehindStreamingCheckpointIsTakenAgain() {
        OpId tabletCheckpoint = checkpoint(2, 16, 100L);

        // In progress (an empty key too, as a stream creates it): taken again if the streaming checkpoint is
        // past it in op id and in time.
        assertTrue(isSnapshotBehindStreamingCheckpoint(KEY, 2, 10, 99L, tabletCheckpoint));
        assertTrue(isSnapshotBehindStreamingCheckpoint(NONE, 1, 30, 50L, tabletCheckpoint));
        // Resumed otherwise: the rows a stream creates (same time, the streaming op id further on), one read
        // on an idle tablet whose streaming row's safe time moved on, and one read at or after the checkpoint.
        assertFalse(isSnapshotBehindStreamingCheckpoint(NONE, 2, 15, 100L, tabletCheckpoint));
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 2, 16, 90L, tabletCheckpoint));
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 3, 1, 90L, tabletCheckpoint));
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 2, 16, 100L, tabletCheckpoint));
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 2, 20, 101L, tabletCheckpoint));
        // No snapshot in progress: nothing to take again.
        assertFalse(isSnapshotBehindStreamingCheckpoint(null, -1, -1, 0, tabletCheckpoint));
        // A tablet without a streaming position: nothing to compare with.
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 2, 10, 50L, null));
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 2, 10, 50L, checkpoint(-1, -1, 0)));
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 2, 10, 50L, checkpoint(0, 0, 100L)));
        // A row without a safe time compares by op id.
        assertTrue(isSnapshotBehindStreamingCheckpoint(KEY, 2, 10, 50L, checkpoint(2, 16, 0)));
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 2, 16, 0, checkpoint(2, 16, 1)));
        // Hybrid times compare unsigned.
        assertTrue(isSnapshotBehindStreamingCheckpoint(KEY, 2, 10, 100L, checkpoint(2, 16, Long.MIN_VALUE)));
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 2, 10, Long.MIN_VALUE, tabletCheckpoint));
    }

    @Test
    public void verifyStreamingCheckpointPastFreshSnapshot() {
        // At or before the snapshot's op id and read time: streaming covers what the snapshot did not read.
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(2, 16, 100L), 2, 16, 100L));
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(2, 10, 90L), 2, 16, 100L));
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(1, 30, 90L), 2, 16, 100L));
        // Ahead in one alone, as on an idle tablet (the row's safe time moved on, or a new term began): no
        // change lies in between.
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(2, 16, 120L), 2, 16, 100L));
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(1, 9, 120L), 2, 10, 100L));
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(2, 17, 100L), 2, 16, 100L));
        // Past both: streaming would skip changes committed after the snapshot was read.
        assertTrue(isStreamingCheckpointPastSnapshot(checkpoint(2, 17, 101L), 2, 16, 100L));
        assertTrue(isStreamingCheckpointPastSnapshot(checkpoint(3, 1, 101L), 2, 16, 100L));
        // A row without a safe time compares by op id.
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(2, 10, 0), 2, 16, 100L));
        assertTrue(isStreamingCheckpointPastSnapshot(checkpoint(2, 17, 0), 2, 16, 100L));
        // Hybrid times compare unsigned.
        assertTrue(isStreamingCheckpointPastSnapshot(checkpoint(2, 17, Long.MIN_VALUE), 2, 16, 100L));
    }

    @Test
    public void verifyStreamingRowIsPastOwnRowsOnlyOncePolled() {
        // As the stream created them: the same safe time, the streaming op id possibly further on. The tablet
        // may not have been polled, so its checkpoint is set again.
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(1, 5, 100L), 1, 5, 100L));
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(1, 7, 100L), 1, 5, 100L));
        // Streamed since: past an untouched own row, and past one that marking the snapshot done left
        // without a safe time.
        assertTrue(isStreamingCheckpointPastSnapshot(checkpoint(1, 12, 150L), 1, 5, 100L));
        assertTrue(isStreamingCheckpointPastSnapshot(checkpoint(1, 12, 150L), 1, 5, 0));
    }
}
