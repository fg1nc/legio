package io.fginc.legio.workflow;

import io.fginc.legio.dataset.api.KeyedDataset;
import java.io.Serializable;

/// The computation of a Dataset step. Implement it with a named record. Its components are its
/// parameters, and those declared [Output] are the steps it reads.
///
/// ```java
/// record Exposure(Output<String, Position> positions) implements DatasetTask<String, Double> {
///     public KeyedDataset<String, Double> plan(DatasetInputs in) {
///         return in.dataset(positions).values()
///                 .toKeyed(Position::desk, Position::amount)
///                 .reduceByKey(Double::sum);
///     }
/// }
/// ```
///
/// @param <K> type of the keys of the result
/// @param <V> type of the values of the result
@FunctionalInterface
public interface DatasetTask<K, V> extends Serializable {
    /// Describes the computation, without running it: no `collect`, no `write`. The same parameters
    /// must describe the same computation.
    ///
    /// @param in the outputs this record declares
    /// @return the dataset whose entries are the output of the step, one per key
    KeyedDataset<K, V> plan(DatasetInputs in);
}
