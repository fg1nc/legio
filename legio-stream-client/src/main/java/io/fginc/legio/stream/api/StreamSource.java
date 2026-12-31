package io.fginc.legio.stream.api;

import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.Serializable;
import java.time.Duration;
import java.util.List;
import java.util.Set;

/**
 * Where a stream reads its elements, without end: a Legio topic, a Kafka topic, the files that
 * appear in a directory. A source cuts its data into {@linkplain Split splits} (a partition of a
 * topic, a file), and one subtask of the stream reads each split, on a member of the cluster.
 *
 * <p><b>Positions.</b> A reader tells where it is with {@link Reader#position()}: the bytes it needs
 * to read on from just after the last element it emitted. The stream keeps the positions of its
 * readers in its checkpoints, and a reader opened again from a kept position must go on from
 * there, without losing or repeating an element. A source that cannot do this still works, with
 * weaker guarantees after a failure.
 *
 * <p><b>Where it runs.</b> {@link #splits} runs on the member that starts the stream, and again
 * when the stream restarts; {@link #open} runs on the member reading the split, possibly several
 * times for one split (a subtask restarts when its member leaves). The source and its splits travel
 * to the members with Java serialization: keep a split small, an id and where to read, not data.
 *
 * @param <T> type of the elements
 * @param <S> type of the splits
 */
public interface StreamSource<T, S extends StreamSource.Split> extends Serializable {

    /// Exact connector and service versions required on a worker running this plan.
    /// Must be safe to inspect without opening the connector or listing its data.
    /// @return the required capabilities, empty for built-in or local operations
    default Set<Capability> requirements() {
        return Set.of();
    }

    /// The splits to read. Each has an {@link Split#id() id} that stays the same from one call to the
    /// next, so that a restarted stream finds each split's position again.
    ///
    /// @param task facilities available on the member running this task
    /// @return the units of work available for assignment to readers
    /// @throws Exception when the data cannot be listed: the stream does not start
    List<S> splits(TaskContext task) throws Exception;

    /// Opens `split` for reading, on the member that reads it.
    ///
    /// @param split unit of work assigned to this reader
    /// @param position where to start, as given by [Reader#position()] before; `null` for
    ///     a split never read, which starts where this source is set to start (the oldest element, or
    ///     the newest)
    /// @param task facilities available on the member running this task
    /// @return a reader positioned to consume the assigned split
    /// @throws Exception fails the subtask, which is started again
    Reader<T> open(S split, byte[] position, TaskContext task) throws Exception;

    /// Opens a split for a job started from a user savepoint. Retention-aware sources
    /// can require strict continuity instead of accepting gaps.
    /// @param split split assigned to the reader
    /// @param position saved position or null for a new split
    /// @param task member facilities
    /// @return reader positioned for replay
    /// @throws Exception if the position cannot be used
    default Reader<T> openFromSavepoint(S split, byte[] position, TaskContext task) throws Exception {
        return open(split, position, task);
    }

    /// {@return A few words on what is read, for the stream's description}
    default String describe() {
        return getClass().getSimpleName();
    }

    /** A part of a source that one subtask reads. */
    interface Split extends Serializable {

        /// {@return the split's name, unique in its source and the same at every {@link
        /// StreamSource#splits} call}
        String id();

        /// {@return the members that would rather read this split, best first: each a member's {@linkplain
        /// Member#uuid() uuid}, its {@code host:port}, or its host} None by default.
        default List<String> preferredMembers() {
            return List.of();
        }
    }

    /** Reads one split. Used by one thread at a time. */
    interface Reader<T> extends AutoCloseable {

        /// Emits the elements available now to `out`, waiting at most `maxWait` for the first one; returns
        /// within about `maxWait` even when nothing came.
        ///
        /// @param maxWait longest the reader should wait for input during this call
        /// @param out collector to receive the records produced during this poll
        /// @return `false` when the split has ended for good (a file read to its end), so that
        ///     the reader is closed; `true` otherwise
        /// @throws Exception fails the subtask, which is started again from its last kept position
        boolean poll(Duration maxWait, Emitter<T> out) throws Exception;

        /// Where this reader is: what [StreamSource#open] needs to go on just after the last element
        /// emitted. Called between two [#poll] calls.
        ///
        /// @return the offset to save for the next recovery
        /// @throws Exception if the source cannot complete this operation
        byte[] position() throws Exception;

        /// The checkpoint that kept `position` is complete: the source may say so outside, for example
        /// commit offsets to a Kafka consumer group. Nothing by default.
        ///
        /// @param position serialized source offset of the completed checkpoint
        /// @throws Exception if the source cannot complete this operation
        default void committed(byte[] position) throws Exception {}

        /// Releases what the reader holds. Nothing by default.
        ///
        /// @throws java.io.IOException if the underlying I/O operation fails
        @Override
        default void close() throws java.io.IOException {}
    }

    /** Receives the elements a reader emits. */
    interface Emitter<T> {

        /// One element, whose event time the stream's watermark strategy gives, or none.
        ///
        /// @param element event to send to the current output
        void emit(T element);

        /// One element and its event time, in milliseconds since the epoch.
        ///
        /// @param element event to send to the current output
        /// @param eventTime timestamp in milliseconds since the Unix epoch
        void emit(T element, long eventTime);
    }
}
