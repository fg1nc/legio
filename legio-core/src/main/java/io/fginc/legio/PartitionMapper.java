package io.fginc.legio;

import java.io.Serializable;
import java.util.Map;
import java.util.stream.Stream;

/**
 * The map side of {@link ClusterExecutor#aggregate}: computes a result from the entries of one
 * partition, on the member that is primary for it. The entries are read from that member's
 * memory, never sent over the network; only the result travels back to the caller.
 *
 * <pre>{@code
 * PartitionMapper<String, Integer, Long> sum = entries -> entries.mapToLong(Map.Entry::getValue).sum();
 * long total = legio.executor().aggregate("scores", sum, Long::sum).join();
 * }</pre>
 *
 * <p>Copied to the members with Java serialization, like a {@link Mandatum}; its classes must be
 * on their classpath, or shipped with {@link Applications#deploy} and the mapper wrapped by
 * {@link Applications#mapper}. Called once per partition, also for partitions without entries of the map,
 * possibly several times for the same partition when its primary changes during the run (only one
 * result per partition is kept).
 *
 * @param <K> key type of the map
 * @param <V> value type of the map
 * @param <R> type of the per-partition result
 */
@FunctionalInterface
public interface PartitionMapper<K, V, R> extends Serializable {

    /// The result for one partition; `entries` is a snapshot taken when the partition was reached.
    ///
    /// @param entries stream of entries from the assigned partition
    /// @return the partial result for this partition
    /// @throws Exception if the partition cannot be processed
    R map(Stream<Map.Entry<K, V>> entries) throws Exception;
}
