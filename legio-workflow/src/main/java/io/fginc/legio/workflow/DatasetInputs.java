package io.fginc.legio.workflow;

import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.KeyedDataset;

/// What a [DatasetTask] or an [ExportTask] can read: the outputs its record declares, complete and immutable, and
/// data outside the cluster.
public interface DatasetInputs {
    /// Opens an output as a dataset.
    ///
    /// @param output a component of the task
    <K, V> KeyedDataset<K, V> dataset(Output<K, V> output);

    /// Opens files or a table outside the cluster. Make the source in the method that plans, with an address and a
    /// password the members know: the parameters of a task are kept on disk, and a source among them is refused.
    ///
    /// The step reads this data again if it starts again. Once it has succeeded, the steps that follow read its
    /// output, whatever becomes of the data. The [key][Workflow.Step#key()] of the step does not cover the content:
    /// put a date or a version in the parameters when it changes.
    ///
    /// @param source class that the members, or the frozen code, have
    <T> Dataset<T> read(DataSource<T, ?> source);
}
