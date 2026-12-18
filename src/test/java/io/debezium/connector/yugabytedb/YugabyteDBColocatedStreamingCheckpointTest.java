package io.debezium.connector.yugabytedb;

import static io.debezium.connector.yugabytedb.YugabyteDBSnapshotChangeEventSource.isSnapshotBehindStreamingCheckpoint;
import static io.debezium.connector.yugabytedb.YugabyteDBSnapshotChangeEventSource.isStreamingCheckpointPastSnapshot;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import io.debezium.connector.yugabytedb.connection.OpId;

/** Rules comparing a colocated snapshot with the streaming checkpoint. No cluster needed. */
public class YugabyteDBColocatedStreamingCheckpointTest {
    private static final byte[] NONE = new byte[0];
    private static final byte[] KEY = {71, 18, 16, 72};

    private static OpId checkpoint(long term, long index, long time) {
        return new OpId(term, index, NONE, -1, time);
    }

    @Test
    public void verifyColocatedSnapshotBehindStreamingCheckpointIsTakenAgain() {
        OpId tabletCheckpoint = checkpoint(2, 16, 100L);

        // Taken again: the checkpoint is past it in op id and time, the stream's empty key included.
        assertTrue(isSnapshotBehindStreamingCheckpoint(KEY, 2, 10, 99L, tabletCheckpoint));
        assertTrue(isSnapshotBehindStreamingCheckpoint(NONE, 1, 30, 50L, tabletCheckpoint));
        // Resumed: rows as the stream creates them, an idle tablet, a read at or after the checkpoint.
        assertFalse(isSnapshotBehindStreamingCheckpoint(NONE, 2, 15, 100L, tabletCheckpoint));
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 2, 16, 90L, tabletCheckpoint));
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 3, 1, 90L, tabletCheckpoint));
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 2, 16, 100L, tabletCheckpoint));
        assertFalse(isSnapshotBehindStreamingCheckpoint(KEY, 2, 20, 101L, tabletCheckpoint));
        // No snapshot in progress: nothing to take again.
        assertFalse(isSnapshotBehindStreamingCheckpoint(null, -1, -1, 0, tabletCheckpoint));
        // No streaming position.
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
        // At or before the snapshot.
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(2, 16, 100L), 2, 16, 100L));
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(2, 10, 90L), 2, 16, 100L));
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(1, 30, 90L), 2, 16, 100L));
        // Ahead in one alone, as on an idle tablet.
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(2, 16, 120L), 2, 16, 100L));
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(1, 9, 120L), 2, 10, 100L));
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(2, 17, 100L), 2, 16, 100L));
        // Past both.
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
        // Rows as the stream creates them: not past, so the tablet is refreshed.
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(1, 5, 100L), 1, 5, 100L));
        assertFalse(isStreamingCheckpointPastSnapshot(checkpoint(1, 7, 100L), 1, 5, 100L));
        // Streamed since: past an untouched row, and one that done marking left without a safe time.
        assertTrue(isStreamingCheckpointPastSnapshot(checkpoint(1, 12, 150L), 1, 5, 100L));
        assertTrue(isStreamingCheckpointPastSnapshot(checkpoint(1, 12, 150L), 1, 5, 0));
    }
}
