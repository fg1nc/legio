package io.fginc.legio;

/// A running or recently finished task on one executor. No task payload, value or exception
/// message is retained. The final state is local to the worker, before delivery to the submitter.
///
/// @param job shared calculation identifier across workers and retries
/// @param kind operation, e.g. CALL, KEY_OWNER, BROADCAST, AGGREGATE, DATASET, JOB, CRON or SERVICE
/// @param stage dataset stage or durable step, negative if there is none
/// @param attempt placement number, aggregation round, dataset attempt ID or durable claim
/// @param caller UUID of the member that dispatched the task
/// @param generation process generation of the caller
/// @param task task ID within the caller's generation
/// @param startedMillis worker start time in epoch milliseconds
/// @param durationNanos elapsed execution time excluding queueing and delivery
/// @param cpuNanos CPU time of the executing thread, negative if unavailable
/// @param allocatedBytes cumulative heap allocation by that thread, negative if unavailable
/// @param state execution state at the time of observation
/// @param resultBytes serialized result size on success, negative otherwise
/// @param error exception class on failure, empty otherwise
public record TaskActivity(
        String job,
        String kind,
        int stage,
        long attempt,
        String caller,
        long generation,
        long task,
        long startedMillis,
        long durationNanos,
        long cpuNanos,
        long allocatedBytes,
        String state,
        long resultBytes,
        String error) {}
