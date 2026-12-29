package io.fginc.legio.engine;

import io.fginc.legio.Member;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/// Bounded execution shared with other engines. The compute provider owns placement and retry.
public interface Compute extends EngineHost.Engine {
    /// Members accepting compute tasks.
    io.fginc.legio.spi.ServiceDirectory.Capability WORKER =
            new io.fginc.legio.spi.ServiceDirectory.Capability("compute", 1);

    /// Return path for task results when the submitting member is not a worker.
    io.fginc.legio.spi.ServiceDirectory.Capability RESULTS =
            new io.fginc.legio.spi.ServiceDirectory.Capability("compute-results", 1);

    /**
     * What a task belongs to. Never used in placement. When a worker has no free slot, its waiting
     * jobs take turns: all the tasks of one job carry the same {@code job}.
     */
    record Context(String job, String kind, int stage, long attempt) {
        public Context {
            if (job.length() > 320) job = job.substring(0, 319) + "…";
            if (kind.length() > 24) kind = "UNKNOWN";
        }
    }

    /// Runs provider code in the same bounded pool as incoming tasks.
    <T> CompletableFuture<T> local(java.util.concurrent.Callable<T> action);

    /// Submit to a specific advertised executor. Fail if that process leaves.
    CompletableFuture<byte[]> submit(Member member, byte[] task, Context context);

    /**
     * Waits for {@code future}. Called from a task, yields the task's compute slot meanwhile: use it
     * for every wait on other tasks, which may need that slot to run. Elsewhere, a plain wait.
     * An interrupted wait cancels {@code future}.
     */
    <T> T await(CompletableFuture<T> future) throws InterruptedException, ExecutionException;
}
