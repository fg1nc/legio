package io.fginc.legio.compute.api;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioConfig.Option;
import java.time.Duration;
import java.util.Map;

/// Compute settings for LegioConfig.Builder.option.
///
/// ```java
/// LegioConfig.builder().option(ComputeOptions.JOB_RETENTION, Duration.ofDays(7))
/// ```
public final class ComputeOptions implements LegioConfig.ServiceEnvironment {
    public ComputeOptions() {}

    private static final Duration SHORTEST = Duration.ofMinutes(1);
    private static final Duration LONGEST = Duration.ofDays(3650);

    /// How long the cluster keeps a job of [io.fginc.legio.ClusterJobs] after its end, whether it succeeded,
    /// failed or was cancelled, before removing it with its result. From one minute to 3,650 days, or zero, the
    /// default, to keep it until [io.fginc.legio.ClusterJobs#remove].
    ///
    /// Once a job is removed, the same detached request starts a new one: choose more than the longest time
    /// after which a client may repeat its request, or read a result. Recurring schedules, services and durable
    /// batches are never removed, nor is a detached result before its own retention ends.
    ///
    /// Each member applies its value to the jobs it is the primary of: set the same one on every member.
    public static final Option<Duration> JOB_RETENTION = new Option<>(Duration.ZERO, v -> {
        if (!v.isZero() && (v.compareTo(SHORTEST) < 0 || v.compareTo(LONGEST) > 0)) {
            throw new IllegalArgumentException("jobRetention must be zero, or from 1 minute to 3650 days: " + v);
        }
    });

    @Override
    public void configure(LegioConfig.Builder builder, Map<String, String> env) {
        LegioConfig.Builder.ifSet(
                env,
                "LEGIO_JOB_RETENTION_MS",
                v -> builder.option(JOB_RETENTION, Duration.ofMillis(Long.parseLong(v))));
    }
}
