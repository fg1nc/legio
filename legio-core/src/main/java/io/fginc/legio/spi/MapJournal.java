package io.fginc.legio.spi;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.List;

/**
 * A partition store that journals changes before applying them to its delegate.
 * The member serializes writes per partition, decides when to sync and whether
 * to admit a recovered copy into the cluster. The provider owns the disk format.
 */
public interface MapJournal extends PartitionStore, AutoCloseable {
    /** When a change is on the disk. */
    public enum Sync {
        /** Before the change returns: a power loss loses nothing acknowledged. */
        ALWAYS,
        /** Within the interval after the change: a power loss loses at most the last interval. */
        INTERVAL,
        /** When the operating system writes it back: a power loss may lose its last seconds. */
        NONE
    }

    /**
     * @param directory where the partitions' journals and snapshots go; this store locks it
     * @param sync      when a change is on the disk
     * @param logBytes  a partition's journals are folded into a snapshot once they hold this many
     *                  bytes and at least as many as its last snapshot
     */
    public record Settings(Path directory, Sync sync, long logBytes) {
        public Settings {
            if (logBytes <= 0) {
                throw new IllegalArgumentException("logBytes must be positive: " + logBytes);
            }
        }
    }

    /** What the journal keeps on disk. The answers never change while the journal is open. */
    @FunctionalInterface
    public interface Kept {
        /** Whether entries of {@code map} are kept. */
        boolean map(String map);

        /** Whether this entry of a kept map is kept: all of them by default. */
        default boolean entry(String map, byte[] key) {
            return true;
        }
    }

    /**
     * What {@link #recover} found.
     *
     * @param partitions   partitions loaded
     * @param entries      entries loaded
     * @param bytes        bytes read
     * @param maxTimestamp latest version timestamp among the entries; 0 when none
     * @param damaged      partitions whose files failed their checks: loaded partly, or not at all
     */
    public record Recovery(int partitions, long entries, long bytes, long maxTimestamp, List<Integer> damaged) {}

    /**
     * Counters since the store opened.
     *
     * @param logBytes       bytes in the journals not yet folded into a snapshot, all partitions
     * @param snapshotBytes  bytes of the snapshots on disk
     * @param records        records appended
     * @param appendedBytes  bytes appended to the journals
     * @param syncs          journal syncs
     * @param syncNanos      time spent in those syncs
     * @param maxSyncNanos   longest sync
     * @param snapshots      snapshots written
     * @param lastSnapshotAt when the last snapshot was written, in milliseconds since the epoch; 0: none
     */
    public record Stats(
            long logBytes,
            long snapshotBytes,
            long records,
            long appendedBytes,
            long syncs,
            long syncNanos,
            long maxSyncNanos,
            long snapshots,
            long lastSnapshotAt) {}

    /** A repeated refusal after the original sync failure has already been reported. */
    public static final class JournalRefusal extends UncheckedIOException {
        private static final long serialVersionUID = 1L;

        public JournalRefusal(int partition, String why) {
            super("Cannot write to the journal of partition " + partition + ": " + why, new IOException(why));
        }
    }

    /** Locked root of the journals and snapshots. */
    Path directory();

    /** Replay valid records before the member starts serving data. */
    Recovery recover() throws IOException;

    /** Flush changes made before the call. A failure must stop subsequent persistent writes. */
    boolean syncDirty();

    /** Reason persistent writes have been disabled, or null while healthy. */
    String failure();

    /** Last recorded heartbeat, or zero when absent. */
    long lastAlive();

    /** Record a heartbeat for the next restart. */
    void markAlive(long now);

    /** Read the membership saved for restart coordination. */
    List<String> readBaseline();

    /** Save the membership chosen by the member. */
    void writeBaseline(List<String> lines);

    /**
     * Drop every partition when the member rejects the recovered state and knows that other members
     * hold all of it.
     */
    void discard();

    /**
     * Drop every partition when the member rejects the recovered state, which may hold the only copy of
     * confirmed writes: its files are kept in a new directory, returned. A journal opened on that
     * directory recovers them, with a last heartbeat and no baseline.
     *
     * @throws UncheckedIOException when the files cannot be kept; nothing is deleted then
     */
    Path setAside();

    /** Counters since opening the journal. */
    Stats stats();

    /** Close journal files and release the directory lock. */
    @Override
    void close();
}
