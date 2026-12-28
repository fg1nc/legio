package io.fginc.legio.compute.protocol;

/// The range of a detached task or its continuation, retained after the task is gone.
public interface BatchRange {
    long start();

    long end();

    /// Map keeping on disk what is decided about this batch, handed to [DurableJobs.Journal]. Null when a
    /// stop of the cluster ends the batch.
    default String store() {
        return null;
    }

    /// Map receiving the results, or null when the range does not say.
    default String output() {
        return null;
    }
}
