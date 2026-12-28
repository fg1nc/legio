package io.fginc.legio.dataset.api;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A job and the execution diagnostics from the same cluster snapshot.
 * See {@link Datasets#jobDiagnostics(String)} and {@link Datasets#jobDiagnostics()}.
 *
 * @param job the original progress snapshot
 * @param stages diagnostics by {@link DatasetJob.Stage#id() stage id}
 */
public record DatasetDiagnostics(DatasetJob job, Map<Integer, Stage> stages) {
    /// Associates a job with an immutable snapshot of its per-stage diagnostics.
    ///
    /// @param job the original progress snapshot
    /// @param stages diagnostics by {@link DatasetJob.Stage#id() stage id}
    public DatasetDiagnostics {
        Objects.requireNonNull(job, "job");
        stages = Map.copyOf(stages);
    }

    /**
     * The stage as planned, and measurements from the latest persisted round.
     *
     * @param parents     ids of the stages whose shuffles this stage reads
     * @param explanation planner text as in {@link Dataset#explain()}, with filter literals and external
     *                    source descriptions hidden, limited to 2048 characters,
     *                    null if unavailable
     * @param durationMicros elapsed time of the recorded rounds, excluding gaps between rounds,
     *                       or -1 before the first measurement
     * @param shuffleBytes bytes written to shuffles by accepted tasks, including recomputed outputs,
     *                     or -1 before the first measurement
     * @param receivedBytes bytes of shuffles the accepted tasks fetched from other members, or -1 before the
     *                      first measurement. A shuffle copied to every member counts once for each that fetched it
     * @param retries additional launches of a task, including speculative copies, or -1 when unknown
     * @param slowest up to three longest accepted tasks by worker time, longest first
     */
    public record Stage(
            List<Integer> parents,
            String explanation,
            long durationMicros,
            long shuffleBytes,
            long receivedBytes,
            long retries,
            List<SlowTask> slowest) {
        /// Snapshots stage dependencies and the slowest tasks for inspection after execution.
        ///
        /// @param parents ids of the stages whose shuffles this stage reads
        /// @param explanation planner text as in [Dataset#explain()], with filter literals and external
        ///     source descriptions hidden, limited to 2048 characters, null if unavailable
        /// @param durationMicros elapsed time of the recorded rounds, excluding gaps between rounds, or -1
        ///     before the first measurement
        /// @param shuffleBytes bytes written to shuffles by accepted tasks, including recomputed outputs,
        ///     or -1 before the first measurement
        /// @param receivedBytes bytes of shuffles the accepted tasks fetched from other members, or -1
        ///     before the first measurement
        /// @param retries additional launches of a task, including speculative copies, or -1 when unknown
        /// @param slowest up to three longest accepted tasks by worker time, longest first
        public Stage {
            parents = List.copyOf(parents);
            slowest = List.copyOf(slowest);
        }
    }

    /**
     * A task timed on its worker, including reading inputs and writing outputs.
     *
     * @param unit zero-based task number
     * @param partition first partition of the task
     * @param partitionCount number of partitions processed together
     * @param piece zero-based piece of a split partition
     * @param pieces total pieces, one for an unsplit partition
     * @param durationMicros elapsed worker time in microseconds
     */
    public record SlowTask(int unit, int partition, int partitionCount, int piece, int pieces, long durationMicros) {}
}
