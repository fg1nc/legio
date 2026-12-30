package io.fginc.legio.workflow;

import java.io.Serializable;

/// The computation of a batch step, one call per index. Implement it with a named record. Its components
/// are its parameters, and those declared [Output] are the steps it reads.
///
/// ```java
/// record Scenario(long seed, Output<String, Position> positions) implements BatchTask<Double> {
///     public Double apply(long index, BatchInputs in) {
///         return Pricing.loss(in.map(positions), new SimulationSeed(seed).forIndex(index));
///     }
/// }
/// ```
///
/// Give the same result for the same index and inputs, and derive random seeds from the index.
///
/// @param <T> type of the results, which becomes the value type of the step's output
@FunctionalInterface
public interface BatchTask<T> extends Serializable {
    /// Returns the value for this index.
    ///
    /// @param index index in the range of the step
    /// @param in the outputs this record declares
    /// @throws Exception fails this index
    T apply(long index, BatchInputs in) throws Exception;
}
