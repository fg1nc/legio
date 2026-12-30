package io.fginc.legio.dataset.client.protocol;

import io.fginc.legio.Applications;
import io.fginc.legio.LegioNode;
import io.fginc.legio.spi.Serializer;
import java.io.Serializable;

/// Where the members find the classes of a dataset, for a module that keeps code of its own. Not an API for
/// applications, which use [Applications].
///
/// Plan and run the dataset with a context class loader that is a [Planner]: each stage then travels with this
/// reference, and the member that computes it reads and runs it with what [#open] gives.
public interface StageCode extends Serializable {
    /// Called for each task, on the member that runs it: keep what is costly to open.
    ///
    /// @throws Exception fails the task, then the job
    Opened open(LegioNode member) throws Exception;

    /// @param classes loads the functions of the stage
    /// @param format reads and writes its elements, for the same classes. The keys it gives must have the same
    ///     bytes on every member
    record Opened(Applications.Classes classes, Serializer format) {}

    /// A context class loader whose code travels by reference.
    interface Planner extends Applications.Classes {
        /// {@return the reference to send}
        StageCode code();
    }
}
