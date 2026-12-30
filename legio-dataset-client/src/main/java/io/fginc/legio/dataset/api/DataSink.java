package io.fginc.legio.dataset.api;

import io.fginc.legio.TaskContext;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.Serializable;
import java.util.Iterator;
import java.util.Set;

/**
 * Where {@link Dataset#write} puts a dataset outside the cluster: files, a database table. Each
 * member writes the partitions it computes, one call per partition.
 *
 * <p><b>Once per partition.</b> A partition can be computed more than once (its task is retried
 * when a member leaves, and the first answer wins): the sink must commit each partition of a write
 * at most once, so that a recomputed partition does not write its elements twice. A write has an
 * id, the same for every attempt of every partition; {@code (writeId, partition)} names what to
 * commit once. Files do it by writing a hidden temporary file and renaming it to the partition's
 * name only if that name is free; a database by inserting the elements and a commit marker, keyed
 * by {@code (writeId, partition)}, in one transaction.
 *
 * <p><b>Where it runs.</b> {@link #prepare} runs on the member that calls {@link Dataset#write},
 * before the job; {@link #write} on the members; {@link #commit} back on the calling member once
 * every partition is written. If that member leaves during the job, another one finishes writing
 * the partitions but {@link #commit} does not run: the export is unfinished until it is
 * {@linkplain Dataset#write(String, DataSink) run again with its id}. The sink travels with Java serialization and
 * must be on each eligible executor's classpath. The plan captures the sink before
 * {@link #prepare} so that placement can be checked first. Mutations of the local
 * sink during preparation are not visible to remote writers.
 *
 * <p><b>Once per export.</b> A sink that returns {@code true} from {@link #repeatable()} accepts to see the
 * whole sequence again, with the same {@code writeId} and number of partitions, after a stop at any point or
 * at the same time as an earlier run believed dead. It must then guarantee:
 * <ul>
 *   <li>{@link #prepare} keeps what the earlier runs of this write made, committed or not. It throws when
 *       it knows {@code writeId} with another number of partitions or another destination;
 *   <li>{@link #write} keeps a partition an earlier run committed, also after {@link #commit}: a late
 *       attempt changes nothing the destination shows;
 *   <li>{@link #commit} finishes what an earlier commit left half done, whichever step it stopped after, and
 *       does nothing when the write is finished. Its effect may have taken place although its caller
 *       got an exception;
 *   <li>none of the three changes what another write shows, unless the application asked to replace it. A
 *       finished write run again never replaces a later one.
 * </ul>
 * The state that tells this apart (names, markers) must be in the destination, never in the sink. The test
 * fixtures of this module check it: extend {@code io.fginc.legio.dataset.testing.DataSinkContract}.
 *
 * @param <T> type of the elements, usually {@link Row}
 */
public interface DataSink<T> extends Serializable {

    /// @return services and connectors required together on each executor of this sink
    default Set<Capability> requirements() {
        return Set.of();
    }

    /// @return services and connectors required on the caller for preparing and committing a write
    default Set<Capability> localRequirements() {
        return Set.of();
    }

    /// Whether the sink keeps the contract of an export run again (see "Once per export" above), which
    /// [Dataset#write(String, DataSink)] requires. A sink that wraps another one returns the other's
    /// answer. `false` by default.
    ///
    /// @return `true` when the same write, run again after a stop at any point, has one visible effect
    default boolean repeatable() {
        return false;
    }

    /// Gets the destination ready (creates a directory, checks a table), before any partition is written.
    /// Nothing by default.
    ///
    /// @param writeId identifier shared by all partition attempts of this write
    /// @param partitions number of output partitions in this write
    /// @throws Exception fails the write before it starts
    default void prepare(String writeId, int partitions) throws Exception {}

    /// Writes partition `partition` of write `writeId`, unless an earlier attempt committed it: then it
    /// writes nothing.
    ///
    /// @param writeId identifier shared by all partition attempts of this write
    /// @param partition zero-based index of the output partition
    /// @param elements the partition's elements; may be left unread when the partition is already
    ///                 committed
    /// @param task     the member writing, and its node
    /// @throws Exception fails the task, which is retried, then the job
    void write(String writeId, int partition, Iterator<? extends T> elements, TaskContext task) throws Exception;

    /// Finishes the write once every partition is committed (a marker file, cleaning temporary files).
    /// Nothing by default.
    ///
    /// @param writeId identifier shared by all partition attempts of this write
    /// @param partitions number of output partitions in this write
    /// @throws Exception if the destination cannot complete this write phase
    default void commit(String writeId, int partitions) throws Exception {}
}
