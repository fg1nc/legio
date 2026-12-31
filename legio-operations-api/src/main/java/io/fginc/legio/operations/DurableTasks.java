package io.fginc.legio.operations;

import io.fginc.legio.api.Compute;
import io.fginc.legio.api.Legio;
import java.io.IOException;
import java.time.Duration;
import java.util.List;

/**
 * One-shot detached tasks. Members and HTTP clients share the same IDs and textual result view.
 * The deployment must stay available until completion. Recovery needs a surviving replica and a
 * majority of data members. A crashed attempt can run again, so make external effects idempotent.
 *
 * <p>Pick a fresh ID before submission, keep it outside this client and never recycle it. Until
 * release, retrying an identical submission with that ID returns the original receipt. Release or
 * destructive retrieval frees the ID, so a late submission can start another execution.
 * The result expires independently of the metadata and rights. These remain until removed.
 */
public interface DurableTasks {
    /** Use the computing member, or a Nuntius client connected to an authorized member. */
    static DurableTasks on(Legio client) {
        if (client.compute() instanceof DurableTasks tasks) return tasks;
        throw new UnsupportedOperationException("Durable tasks unavailable");
    }

    /** Retain the successful result for 24 hours, accessible by the submitting member. */
    default Compute.Receipt submitTask(String id, Compute.Task task) throws IOException, InterruptedException {
        return submitTask(id, task, List.of(), List.of(), Duration.ofDays(1));
    }

    /**
     * Submit a deployed task. Readers and controllers are stable member IDs, not user names.
     * Controllers can also read. Retention starts at publication, in whole milliseconds from 1 ms
     * to 30 days. After a lost receipt repeat the identical request, including the grants and retention.
     */
    Compute.Receipt submitTask(
            String id, Compute.Task task, List<String> readers, List<String> controllers, Duration retention)
            throws IOException, InterruptedException;

    /** Current state and attempt count, or null for an unknown or released ID. */
    Compute.Job taskStatus(String id) throws IOException, InterruptedException;

    /** Read a successful, unexpired result without consuming it. Does not wait for completion. */
    Compute.JobResult readResult(String id) throws IOException, InterruptedException;

    /** Request interruption and keep the cancellation visible. False for an unknown or already finished task. */
    boolean cancelTask(String id) throws IOException, InterruptedException;

    /**
     * Release a terminal task, including its registration and any retained result. Returns false if
     * absent or another operation changed it. Refuses unfinished work. Does not erase application maps.
     */
    boolean releaseResult(String id) throws IOException, InterruptedException;

    /**
     * Return a successful result only if this call removed the execution it read. Concurrent calls
     * cannot both take the same result in a connected cluster. After a lost response it may be gone
     * for good. Prefer readResult, durable application storage and releaseResult for valuable outputs.
     */
    Compute.JobResult takeResult(String id) throws IOException, InterruptedException;
}
