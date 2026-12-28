package io.fginc.legio.compute.protocol;

import io.fginc.legio.ClusterJobs;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.JobReceipt;
import io.fginc.legio.engine.EngineHost;
import java.util.List;

/// Compute extension for detached batches that outlive the stop of the cluster. Jobs stay in memory: the
/// batch engine keeps the decisions on disk and puts the jobs back.
public interface DurableJobs extends EngineHost.Engine {
    /// What a member allowed to control a batch decided about it.
    enum Decision {
        RUN,
        PAUSE,
        CANCEL,
        REMOVE
    }

    /// Keeps decisions on disk.
    @FunctionalInterface
    interface Journal {
        /// Returns once the decision survives a stop. PAUSE, CANCEL and REMOVE are recorded before the job
        /// changes, RUN after: a stop between the two never starts a batch that someone wanted stopped.
        /// Called again after each change with what the job does, whether the change won or not.
        ///
        /// @param store what [BatchRange#store()] returned
        /// @throws io.fginc.legio.api.LegioException if the decision may be lost. The job does not change
        /// then
        void record(String store, String id, Decision decision);
    }

    /// Call once, before the member joins. Without a journal, this member cannot control durable batches.
    void recordWith(Journal journal);

    /// As [ClusterJobs#submitDetached], on behalf of the member that submitted the batch first.
    ///
    /// @param submitter member that keeps the rights of the submitter
    /// @param paused whether the job waits for a [Decision#RUN]
    JobReceipt submit(String id, JobDefinition definition, String submitter, boolean paused);

    /// A durable batch as its job shows it, without its rights.
    ///
    /// @param state as in [io.fginc.legio.operations.DetachedBatches.BatchView]
    /// @param store what [BatchRange#store()] returned
    /// @param output what [BatchRange#output()] returned
    record Durable(String id, String state, String owner, long start, long end, String store, String output) {}

    /// The durable batches whose job is there, whatever the rights of this member.
    ///
    /// @param id one batch, or null for all
    List<Durable> durables(String id);

    /// State of any job, whatever the rights of this member. Null when there is none.
    ClusterJobs.State state(String id);
}
