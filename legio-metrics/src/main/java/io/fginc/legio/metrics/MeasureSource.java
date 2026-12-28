package io.fginc.legio.metrics;

import io.fginc.legio.LegioNode;
import io.fginc.legio.metrics.NodeMetrics.Measure;
import java.util.List;

/// Measurements an optional module adds to [NodeMetrics#measures()], found with [java.util.ServiceLoader].
public interface MeasureSource {
    /// Called on each scrape: answer from this member alone, without asking the others.
    ///
    /// @return nothing when the member does not run what this source measures
    List<Measure> measures(LegioNode node);
}
