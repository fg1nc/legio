package io.fginc.legio.stream.api;

import io.fginc.legio.TaskContext;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.Serializable;
import java.util.Set;

/**
 * Where a stream writes its elements: a Legio topic, a Kafka topic, files. Each subtask of the
 * stream's sink has its own {@link Writer}.
 *
 * <p><b>Two phases.</b> A writer makes what it wrote visible in two steps, so that a stream can
 * write each element exactly once in spite of failures: {@link Writer#prepare} makes it durable
 * but not visible yet (a transaction left open, a hidden file) and returns what is needed to finish;
 * {@link Writer#commit} makes it visible once the checkpoint it belongs to is complete in the whole
 * cluster; {@link Writer#abort} drops it when the job ends (cancelled or failed) before that
 * checkpoint completes. After a restart, the stream calls {@code commit} again with the bytes
 * {@code prepare} returned, possibly on another member and on a new writer: it must be idempotent
 * and work from those bytes alone. What a writer that died prepared for a checkpoint that never
 * completed is not in any kept checkpoint: the new writer drops it in {@link Writer#recover}.
 *
 * <p>A stream that takes no checkpoints still calls {@code prepare} then {@code commit} from time to
 * time, so that what is written becomes visible: each element is then written at least once.
 *
 * @param <T> type of the elements
 */
public interface StreamSink<T> extends Serializable {

    /// Whether a new job can write after a clean stop, with fresh writer indices and
    /// checkpoint numbers, without recovering transactions from the previous job.
    /// @return true only when replay and rescaling are safe for this sink
    default boolean supportsSavepointReplay() {
        return false;
    }

    /// Exact connector and service versions required on a worker running this plan.
    /// Must be safe to inspect without opening the connector or listing its data.
    /// @return the required capabilities, empty for built-in or local operations
    default Set<Capability> requirements() {
        return Set.of();
    }

    /// Opens the writer of subtask `subtask`, one of `parallelism`, on the member that runs it.
    ///
    /// @param subtask zero-based writer index within this operator
    /// @param parallelism total number of concurrent writers for this sink
    /// @param task facilities available on the member running this task
    /// @return the writer for the assigned subtask
    /// @throws Exception fails the subtask, which is started again
    Writer<T> open(int subtask, int parallelism, TaskContext task) throws Exception;

    /// {@return A few words on what is written, for the stream's description}
    default String describe() {
        return getClass().getSimpleName();
    }

    /** Writes for one subtask. Used by one thread at a time. */
    interface Writer<T> extends AutoCloseable {

        /// Writes one element, not visible before a [#commit].
        ///
        /// @param element event to send to the current output
        /// @throws Exception if the destination cannot process this operation
        void write(T element) throws Exception;

        /// Makes what was written since the last call durable, not visible, as part of checkpoint
        /// `checkpoint`.
        ///
        /// @param checkpoint checkpoint number identifying the transaction
        /// @return what [#commit] and [#abort] need, kept in the checkpoint: small, such
        ///     as a transaction id or file names; empty when nothing was written
        /// @throws Exception if the destination cannot process this operation
        byte[] prepare(long checkpoint) throws Exception;

        /// Checkpoint `checkpoint` is complete: makes what it prepared visible. Idempotent, and works from
        /// `prepared` alone, on any writer of the same subtask.
        ///
        /// @param checkpoint checkpoint number identifying the transaction
        /// @param prepared serialized transaction handle returned during preparation
        /// @throws Exception if the destination cannot process this operation
        void commit(long checkpoint, byte[] prepared) throws Exception;

        /// Checkpoint `checkpoint` will never complete: drops what it prepared. Idempotent. Nothing by
        /// default.
        ///
        /// @param checkpoint checkpoint number identifying the transaction
        /// @param prepared serialized transaction handle returned during preparation
        /// @throws Exception if the destination cannot process this operation
        default void abort(long checkpoint, byte[] prepared) throws Exception {}

        /// Called once after [StreamSink#open], before any write: the subtask starts from checkpoint
        /// `checkpoint` (`-1` when it starts afresh), and what that checkpoint prepared is committed
        /// already. Whatever earlier writers of the same subtask prepared and is not committed by now
        /// never will be (they died between `prepare` and the checkpoint's completion): drops it, such as
        /// hidden files or open transactions of this subtask. Nothing by default.
        ///
        /// @param checkpoint checkpoint number identifying the transaction
        /// @throws Exception if the destination cannot process this operation
        default void recover(long checkpoint) throws Exception {}

        /// Releases what the writer holds; what was not prepared is lost. Nothing by default.
        ///
        /// @throws java.io.IOException if the underlying I/O operation fails
        @Override
        default void close() throws java.io.IOException {}
    }
}
