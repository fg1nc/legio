package io.fginc.legio.workflow;

import io.fginc.legio.dataset.api.KeyedDataset;

/// What a [DatasetTask] can read: the outputs its record declares, complete and immutable.
public interface DatasetInputs {
    /// Opens an output as a dataset.
    ///
    /// @param output a component of the task
    <K, V> KeyedDataset<K, V> dataset(Output<K, V> output);
}
