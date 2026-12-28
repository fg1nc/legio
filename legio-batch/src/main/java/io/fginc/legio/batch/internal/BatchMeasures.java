package io.fginc.legio.batch.internal;

import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.metrics.MeasureSource;
import io.fginc.legio.metrics.NodeMetrics.Measure;
import java.util.List;

/// Totals over the batches of one member: none carries the name of a batch, so that series do not pile up.
public final class BatchMeasures implements MeasureSource {
    @Override
    public List<Measure> measures(LegioNode node) {
        var batches = MemberContext.of(node).engine(BatchProvider.class);
        if (batches == null) return List.of();
        var running = List.copyOf(batches.live.values());
        long unsaved =
                running.stream().mapToLong(batch -> batch.live().unsaved()).sum();
        long idle = running.stream().mapToLong(LiveBatch::idleNanos).max().orElse(0);
        var protection = batches.protection();
        return List.of(
                new Measure(
                        "batch_running", "Coordinated and durable batches this member drives.", false, running.size()),
                new Measure(
                        "batch_unsaved_indices",
                        "Indices computed for these batches and not saved yet.",
                        false,
                        unsaved),
                new Measure(
                        "batch_idle_seconds",
                        "Time since the slowest of these batches last saved something; 0 without batch.",
                        false,
                        idle / 1e9),
                new Measure(
                        "batch_saved_indices_total", "Indices saved, failures included.", true, batches.saved.get()),
                new Measure(
                        "batch_failed_indices_total",
                        "Saved indices whose computation threw.",
                        true,
                        batches.failed.get()),
                new Measure(
                        "batch_redone_indices_total",
                        "Indices computed again after an interruption, at most.",
                        true,
                        batches.redone.get()),
                new Measure(
                        "batch_spare_machines",
                        "Machines that can still stop without holding the durable batches; negative when they wait.",
                        false,
                        protection.spare()),
                new Measure(
                        "voters_absent",
                        "Fixed voters this member does not see.",
                        false,
                        protection.absent().size()));
    }
}
