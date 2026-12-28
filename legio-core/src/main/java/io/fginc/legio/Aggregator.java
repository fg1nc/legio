package io.fginc.legio;

import java.io.Serializable;

/**
 * A computation over the matching entries of a map, done where the entries are:
 * {@link LegioMap#aggregate}. Each member folds the entries of each partition it is primary for into
 * an accumulation ({@link #zero}, {@link #add}); the caller receives one accumulation per partition,
 * merges them ({@link #combine}) and finishes ({@link #result}). Only the accumulations cross the
 * network. {@code io.fginc.legio.query.Aggregators} has the usual ones.
 *
 * <pre>{@code
 * long adults = people.aggregate(Aggregators.count(), Predicates.greaterOrEqual("age", 18));
 * Map<String, Double> ageByCity = people.aggregate(Aggregators.groupBy("city", Aggregators.avg("age")));
 * }</pre>
 *
 * <p>The aggregator travels like an {@link EntryPredicate} (Java serialization, classes on the
 * members' class path); an accumulation travels back through the configured
 * {@link io.fginc.legio.spi.Serializer}: use JDK values, collections, records or registered types. Keep
 * the methods pure: {@link #add} may run again for a partition that moved during the query, on
 * another accumulation, and the caller keeps only one per partition.
 *
 * @param <K> key type
 * @param <V> value type
 * @param <A> accumulation, sent from the members to the caller
 * @param <R> result
 */
public interface Aggregator<K, V, A, R> extends Serializable {

    /// {@return the accumulation of no entry}
    A zero();

    /// `accumulation` with one more entry; may return the same object, changed.
    ///
    /// @param accumulation partial result for the entries seen so far
    /// @param key current entry key
    /// @param value current entry value
    /// @return the partial result including the current entry
    /// @throws Exception if the entry cannot be incorporated into the aggregate
    A add(A accumulation, K key, V value) throws Exception;

    /// Both accumulations merged; may return one of them, changed.
    ///
    /// @param left partial state from one group of entries
    /// @param right partial state from another group of entries
    /// @return the state for the combined group
    A combine(A left, A right);

    /// The result of the merged accumulation of every partition.
    ///
    /// @param accumulation partial result for the entries seen so far
    /// @return the final value derived from the accumulated state
    R result(A accumulation);
}
