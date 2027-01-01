package io.fginc.legio.stream;

import io.fginc.legio.stream.api.SubtaskId;
import java.io.InputStream;
import java.time.Duration;
import java.util.Collection;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;

/**
 * How the stream runtime takes part in checkpoints. The runtime asks here which barrier its source
 * subtasks inject into their output, carries barriers in order with the elements, aligns them on
 * the inputs of each subtask, and snapshots a subtask's state when a barrier has passed it; the
 * snapshot (operator state, reader positions, what sink writers prepared) is handed over here. When
 * a checkpoint is complete, the runtime is told, so that sinks commit and readers acknowledge.
 *
 * <p>What decides when a checkpoint starts, where snapshots are kept and when a checkpoint is
 * complete is the implementation's business. Each job takes checkpoints or not, as the member
 * that submitted it was set ({@code streamCheckpointInterval}); without checkpoints, barriers
 * never come, {@link #restore} finds nothing and a restarted stream reads its sources from where
 * they are set to start.
 *
 * <p>Implementations are thread-safe. Restore and job lifecycle calls may access cluster storage.
 */
public interface Checkpoints {

    /** No barrier to inject. */
    long NONE = io.fginc.legio.stream.api.StreamRuntime.NO_CHECKPOINT;

    /**
     * The checkpoint that source subtask {@code source} must start by sending its barrier
     * downstream before its next element; {@link #NONE} when there is none. Called between two
     * polls of the subtask's reader. Always {@link #NONE} for a source of an earlier generation than
     * the last one {@linkplain #begin begun}, once this member knows of it.
     */
    long barrier(SubtaskId source);

    /**
     * Subtask {@code subtask} has passed checkpoint {@code checkpoint}: its barrier came on every
     * input, and it writes its snapshot at that point here. The subtask has acknowledged the
     * checkpoint once {@link SnapshotWriter#acknowledge} was called and everything is stored; a
     * snapshot left before never counts. Counts only when {@code subtask} is of
     * the generation last {@linkplain #begin begun} for its job: a subtask of an earlier generation,
     * still running where its stop was lost, cannot complete a checkpoint.
     *
     * @param open whether the subtask still runs; once false, what it writes may be dropped
     */
    SnapshotWriter snapshot(SubtaskId subtask, long checkpoint, BooleanSupplier open);

    /**
     * What subtask {@code subtask} starts from after a start or a restart: the snapshot it took in
     * the last complete checkpoint of its job, or {@code null} before the first completion. The
     * generation of {@code subtask} plays no part: a new generation starts from what an earlier
     * one acknowledged.
     *
     * @throws io.fginc.legio.api.LegioException if a completed checkpoint cannot be restored
     */
    Restored restore(SubtaskId subtask);

    /**
     * What subtask {@code subtask} starts from in a deployment that {@link #begin} answered with
     * {@code from}: its snapshot in exactly that checkpoint, so that every subtask of the deployment
     * starts from the same one; {@code null} when {@code from} names none.
     *
     * @throws io.fginc.legio.api.LegioException if the snapshot cannot be read
     */
    Restored restore(SubtaskId subtask, Start from);

    /**
     * Calls {@code listener} with each checkpoint of {@code job} once it is complete, in increasing
     * order, on this member. Closing the returned handle stops the calls.
     */
    AutoCloseable onComplete(String job, LongConsumer listener);

    /**
     * The snapshot a subtask took in checkpoint {@code checkpoint}. Reading {@code state} may access
     * cluster storage, and throws a {@link io.fginc.legio.api.LegioException} when a part is missing.
     */
    record Restored(long checkpoint, InputStream state) {}

    /**
     * Where the subtasks of a deployment start: the last complete checkpoint of the job, and the
     * generation whose snapshots it holds; {@link #NONE} as checkpoint before the first completion.
     */
    record Start(long checkpoint, long generation) {
        /** No checkpoint to start from. */
        public static final Start NOTHING = new Start(NONE, 0);
    }

    // --- job lifecycle ---

    /**
     * Job {@code job} starts with {@code subtasks}, all of them and all of one generation: a
     * checkpoint is complete once each has {@linkplain SnapshotWriter#acknowledge acknowledged} it, and subtasks of
     * any other generation are not heard from then on. The job's coordinator calls it before its
     * subtasks {@linkplain #restore restore}: when the job starts, when it starts again after a
     * failure, and when a member takes the coordination over. A checkpoint not complete by then never
     * will be; the numbering goes on from the highest number used, never reusing one. A checkpoint
     * starts {@code interval} after the end of the one before, and is aborted when not complete
     * after {@code timeout}: the job's settings, the same on every member. May wait for a write in
     * the cluster, unlike the other methods. Returns where the subtasks start from, the same for all.
     */
    default Start begin(String job, Collection<SubtaskId> subtasks, Duration interval, Duration timeout) {
        return Start.NOTHING;
    }

    /**
     * Whether this member triggers the checkpoints of {@code job}: once {@link #begin} returned here,
     * until another member begins the job again, or it ends. True by default.
     */
    default boolean triggering(String job) {
        return true;
    }

    /**
     * Job {@code job} has ended for good (cancelled, failed or finished): its checkpoints are
     * dropped, and none completes any more. Returns the last one that completed, whose output the
     * sinks may still have to commit; {@link #NONE} for none.
     */
    default long end(String job) {
        return NONE;
    }
}
