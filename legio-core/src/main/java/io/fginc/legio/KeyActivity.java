package io.fginc.legio;

import java.util.List;

/// Local placement and on-demand observations for one key. No value is read.
/// @param partition partition of the serialized key
/// @param replicas assigned members, primary first
/// @param samples counters from responding members (at most eight), omitted if unavailable
public record KeyActivity(int partition, List<String> replicas, List<Sample> samples) {
    /// Immutable snapshot.
    public KeyActivity {
        replicas = List.copyOf(replicas);
        samples = List.copyOf(samples);
    }

    /// Compare only two observations of the same member, generation and series.
    /// @param uuid member identifier
    /// @param generation process generation
    /// @param series identifier of this uninterrupted observation on the member
    /// @param reads primary reads including misses
    /// @param writes mutations applied on the primary, independent of client acknowledgement
    /// @param backups accepted backup messages including retries
    public record Sample(String uuid, long generation, long series, long reads, long writes, long backups) {}
}
