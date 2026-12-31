package io.fginc.legio.workflow.internal;

import java.util.function.Function;

/// What a member does for the workflows of the cluster, as seen by [WorkflowProvider]. The class
/// [io.fginc.legio.workflow.Workflows] gives the implementation when it loads, so that nothing of it is public.
public interface Conducting {
    /// Takes over the workflows nobody conducts. Called every second by one thread at a time, and never throws.
    void scan();

    /// Answers [WorkflowProvider#LIST] and [WorkflowProvider#HISTORY], for the whole cluster.
    ///
    /// @throws IllegalArgumentException for another operation
    byte[] answer(String operation, byte[] payload);

    /// Stops conducting. The other members take over once this one has left.
    void close();

    static void serve(Function<WorkflowProvider, Conducting> factory) {
        Holder.factory = factory;
    }

    final class Holder {
        static volatile Function<WorkflowProvider, Conducting> factory;

        private Holder() {}
    }
}
