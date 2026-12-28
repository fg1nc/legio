package io.fginc.legio.dataset.api;

import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.Serializable;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

/**
 * Where a dataset reads its elements from outside the cluster: files, a database. A source cuts
 * its data into {@linkplain Split splits}, one partition of the dataset each, then reads each split
 * on the member that computes its partition. {@link Datasets#read} makes the dataset.
 *
 * <pre>{@code
 * Dataset<Row> orders = datasets.read(source).where(Filter.gt("amount", 100));
 * }</pre>
 *
 * <p><b>Where it runs.</b> {@link #splits()} runs once, on the member that calls
 * {@link Datasets#read}; {@link #read} runs on the members, possibly several times for one split
 * (a task is retried when its member leaves). The source and its splits travel to the members: the
 * source with Java serialization, as the functions of a dataset do, the splits with the node's
 * {@link io.fginc.legio.spi.Serializer}, as elements do (records are compact). Both must be on each
 * eligible executor's classpath, and a split should stay small: a path, a range, not the data itself.
 *
 * <p><b>Filters.</b> {@link Dataset#where} offers each part of its filter to {@link #accepts}; the
 * accepted parts reach {@link #read}, which must then return only the elements that pass them. A
 * source that cannot apply a filter refuses it, and the filter runs on the elements read.
 *
 * <p>A reader that holds resources (a file, a connection) returns an iterator that is also
 * {@link AutoCloseable}: it is closed once the partition is read, or when the task fails.
 *
 * @param <T> type of the elements, usually {@link Row}
 * @param <S> type of the splits
 */
public interface DataSource<T, S extends DataSource.Split> extends Serializable {

    /// @return services and connectors required together on each executor of this source
    default Set<Capability> requirements() {
        return Set.of();
    }

    /// @return services and connectors required on the caller for listing splits
    default Set<Capability> localRequirements() {
        return Set.of();
    }

    /// The splits of the data, one partition each, in order. Called once per [Datasets#read].
    ///
    /// @return the units of work available for assignment to readers
    /// @throws Exception when the data cannot be listed: [Datasets#read] throws it
    List<S> splits() throws Exception;

    /// The elements of `split` that pass `filter`, on the member computing its partition.
    ///
    /// @param split unit of work assigned to this reader
    /// @param filter what this source accepted of the dataset's filters, `null` for none
    /// @param task   the member reading, and its node
    /// @return an iterator over the records of this split
    /// @throws Exception fails the task, then the job
    Iterator<T> read(S split, Filter filter, TaskContext task) throws Exception;

    /// Whether [#read] can apply `filter` itself (one part of an `and`). By default none: every filter
    /// runs on the elements read.
    ///
    /// @param filter row condition proposed for pushdown into the source
    /// @return whether this source can evaluate the full condition itself
    default boolean accepts(Filter filter) {
        return false;
    }

    /// {@return A few words on what is read, for {@link Dataset#explain()}}
    default String describe() {
        return getClass().getSimpleName();
    }

    /**
     * A part of a source's data that one task reads.
     *
     * <p>A split read best on some members (the members with the file on their disk) names them in
     * {@link #preferredMembers()}: the task then runs on one of them if it is in the cluster and not
     * overloaded, elsewhere otherwise.
     */
    interface Split extends Serializable {

        /// {@return the members that would rather read this split, best first: each a member's {@linkplain
        /// Member#uuid() uuid}, its {@code host:port}, or its host} None by default.
        default List<String> preferredMembers() {
            return List.of();
        }
    }
}
