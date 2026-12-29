package io.fginc.legio.compute.protocol;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Member;
import java.util.Map;
import java.util.Objects;

/// Worker-local slot policy. Callers are identified by their submitting member ID. The tasks that
/// a task sends count for the caller of the first one.
/// Higher priorities run first. A waiting application gains one priority point every
/// {@code grantsPerBoost} admissions until it gets a turn.
public record ComputeScheduling(Map<String, String> callers, Map<String, Limit> applications, int grantsPerBoost) {
    /// Configure with LegioConfig.Builder.option on each compute worker.
    public static final LegioConfig.Option<ComputeScheduling> POLICY =
            new LegioConfig.Option<>(new ComputeScheduling(Map.of(), Map.of(), 1), Objects::requireNonNull);

    /// Unmapped members share a priority-zero application with no additional slot limit.
    public ComputeScheduling {
        callers = Map.copyOf(callers);
        applications = Map.copyOf(applications);
        if (grantsPerBoost < 1) throw new IllegalArgumentException("grantsPerBoost must be positive");
        for (String name : applications.keySet()) {
            if (name.isBlank()) throw new IllegalArgumentException("Blank application name");
        }
        for (var entry : callers.entrySet()) {
            Member.checkId(entry.getKey());
            if (!applications.containsKey(entry.getValue())) {
                throw new IllegalArgumentException("Unknown application: " + entry.getValue());
            }
        }
    }

    /// Maximum concurrent tasks on this worker, still subject to the member-wide taskConcurrency.
    public record Limit(int priority, int slots) {
        public Limit {
            if (slots < 1) throw new IllegalArgumentException("slots must be positive");
        }
    }
}
