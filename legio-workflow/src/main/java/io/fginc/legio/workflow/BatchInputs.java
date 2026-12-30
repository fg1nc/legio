package io.fginc.legio.workflow;

import io.fginc.legio.batch.DurableBatch;

/// What a [BatchTask] can read: the outputs its record declares, complete and immutable.
public interface BatchInputs {
    /// Opens an output, readable by key.
    ///
    /// @param output a component of the task
    <K, V> DurableBatch.Source<K, V> map(Output<K, V> output);
}
