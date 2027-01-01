package io.fginc.legio.compute;

import io.fginc.legio.ClusterJobs;
import io.fginc.legio.LegioNode;
import io.fginc.legio.metrics.MeasureSource;
import io.fginc.legio.metrics.NodeMetrics.Measure;
import java.util.List;

/// Size of the job registry. Add the members up: each one counts the registrations it is the primary of.
public final class JobMeasures implements MeasureSource {
    @Override
    public List<Measure> measures(LegioNode node) {
        if (!(node.service(ClusterJobs.class).orElse(null) instanceof Jobs jobs)) return List.of();
        var size = jobs.size();
        if (size == null) return List.of();
        return List.of(
                new Measure(
                        "jobs_registered",
                        "Jobs, schedules and services registered, in the partitions this member is primary for.",
                        false,
                        size.registered()),
                new Measure(
                        "jobs_finished",
                        "Those of them that are over and stay registered until their removal.",
                        false,
                        size.finished()));
    }
}
