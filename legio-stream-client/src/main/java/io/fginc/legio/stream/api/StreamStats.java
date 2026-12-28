package io.fginc.legio.stream.api;

/**
 * What the stream subtasks run on one member did since it started: see {@link Streams#localStats()}.
 * Add up the members' stats for the whole cluster.
 *
 * @param subtasks       subtasks running on this member now
 * @param elementsIn     elements read by sources and received from other subtasks
 * @param elementsOut    elements sent to other subtasks and written to sinks
 * @param lateElements   elements that came too late for their windows and were dropped
 * @param backpressureMs time subtasks spent waiting for credit from a slower subtask downstream
 */
public record StreamStats(int subtasks, long elementsIn, long elementsOut, long lateElements, long backpressureMs) {

    /// These counters plus `other`'s.
    ///
    /// @param other counters to include in the aggregate
    /// @return the combined statistics
    public StreamStats plus(StreamStats other) {
        return new StreamStats(
                subtasks + other.subtasks,
                elementsIn + other.elementsIn,
                elementsOut + other.elementsOut,
                lateElements + other.lateElements,
                backpressureMs + other.backpressureMs);
    }
}
