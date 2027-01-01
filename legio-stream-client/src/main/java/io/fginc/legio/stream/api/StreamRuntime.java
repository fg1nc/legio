package io.fginc.legio.stream.api;

import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Duration;
import java.util.List;
import java.util.Set;

/**
 * Runs the code of streams on this node. The engine moves plans, elements and snapshots as bytes,
 * places subtasks and carries elements, watermarks and barriers between them; the runtime turns a
 * plan into operators and runs them. The API provides the Java runtime.
 *
 * <p>A plan is cut into operators, numbered from the sources on: operator 0 reads the source's
 * splits, and each later operator receives the elements of the one before it, routed by the hash of
 * their key.
 */
public interface StreamRuntime {
    /// Routes a serialized key identically during live shuffles and savepoint redistribution.
    /// @param key encoded key
    /// @param parallelism number of operator subtasks
    /// @return target subtask index
    static int route(byte[] key, int parallelism) {
        int h = java.util.Arrays.hashCode(key);
        h ^= h >>> 16;
        h *= 0x85ebca6b;
        h ^= h >>> 13;
        return Math.floorMod(h, parallelism);
    }

    /** A task without a completed checkpoint starts at its initial position. */
    long NO_CHECKPOINT = -1;

    /**
     * The splits of the plan's source, listed on this member.
     *
     * @throws Exception when the source cannot list them: the job does not start, or waits to restart
     */
    List<Split> splits(byte[] plan) throws Exception;

    /** Plan metadata needed before the first call to the source. */
    record Plan(int operators, Set<Capability> requirements) {
        public Plan {
            requirements = Set.copyOf(requirements);
        }
    }

    /** Determines the operator count and connector contracts without enumerating splits. */
    Plan describe(byte[] plan);

    /**
     * Opens subtask {@code id} of {@code plan}.
     *
     * @param parallelism the number of subtasks of each operator
     * @param splits      for a subtask of operator 0, the splits it reads, as {@link Split#bytes()};
     *                    empty otherwise
     * @param checkpoint  the checkpoint {@code state} comes from; {@link StreamRuntime#NO_CHECKPOINT} for a fresh start
     * @param state       the subtask's snapshot in that checkpoint, read before this method returns, or {@code null}
     * @throws Exception thrown by the application's code: fails the subtask
     */
    Logic open(SubtaskId id, byte[] plan, int[] parallelism, List<byte[]> splits, long checkpoint, InputStream state)
            throws Exception;

    /**
     * One split of a source.
     *
     * @param id        unique in the source, the same at every listing
     * @param preferred members that would rather read it: uuid, {@code host:port} or host
     * @param bytes     the split, as the runtime reads it back in {@link #open}
     */
    record Split(String id, List<String> preferred, byte[] bytes) {}

    /**
     * What a subtask runs: called by one thread at a time, the subtask's. Exceptions fail the
     * subtask.
     */
    interface Logic extends AutoCloseable {

        /**
         * For a subtask of operator 0: reads what its splits have, waiting at most {@code maxWait},
         * and gives it to {@code out}, with the watermark of its splits.
         *
         * @return false once every split has ended
         */
        boolean poll(Duration maxWait, Output out) throws Exception;

        /** One element from upstream: its serialized key and value, its event time or {@link Long#MIN_VALUE}. */
        void process(byte[] key, byte[] value, long time, Output out) throws Exception;

        /** The watermark of the subtask's inputs went up to {@code watermark}. */
        void watermark(long watermark, Output out) throws Exception;

        /** The member's clock reached {@code now}, past {@link #nextTimer()}. */
        void time(long now, Output out) throws Exception;

        /** When the next processing-time timer is due, in clock millis; {@link Long#MAX_VALUE} for none. */
        long nextTimer();

        /** Writes the subtask's state at checkpoint {@code checkpoint} to {@code out}: sinks prepare what they wrote. */
        void snapshot(long checkpoint, OutputStream out) throws Exception;

        /** Checkpoint {@code checkpoint} is complete in the cluster: sinks commit, readers acknowledge. */
        void complete(long checkpoint) throws Exception;

        /** Makes what sinks wrote visible now, without a checkpoint: prepare then commit as {@code number}. */
        void commitSinks(long number) throws Exception;

        /**
         * The job ended for good (cancelled or failed): what sinks prepared for checkpoints that did
         * not complete will never be committed, so they abort it. Not called when the subtask only
         * stops for a restart: a later generation may still commit it.
         */
        void abort() throws Exception;

        /** Every input has ended: fires what waits for time to pass. */
        void end(Output out) throws Exception;

        /** Elements found too late for their windows since the subtask opened. */
        long lateElements();

        @Override
        void close();
    }

    /** Where a subtask sends what it produces. */
    interface Output {

        /** One element for the next operator, routed by the hash of {@code key}; ignored by the last operator. */
        void emit(byte[] key, byte[] value, long time);

        /** The watermark of a subtask of operator 0 went up to {@code watermark}. */
        void watermark(long watermark);

        /** Every split of a subtask of operator 0 is idle: its watermark holds nothing back downstream. */
        void idle();
    }
}
