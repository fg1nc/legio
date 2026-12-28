package io.fginc.legio;

import java.util.List;

/// A point-in-time maintenance estimate. No writes are fenced and no capacity is reserved.
/// [LegioNode#startMaintenance] always repeats the checks with local admission closed.
///
/// @param uuid member that would leave placement
/// @param generation process generation checked
/// @param checkedAt end of the preview in epoch milliseconds
/// @param destinations estimated changes per destination, empty when local checks prevent planning
/// @param reason first failed check, or an empty string on success
public record MaintenancePreview(
        String uuid, long generation, long checkedAt, List<Destination> destinations, String reason) {
    public MaintenancePreview {
        destinations = List.copyOf(destinations);
    }

    /// {@return whether the observed preflight checks passed}
    public boolean feasible() {
        return reason.isEmpty();
    }

    /// New copies and primary assignments on a remaining member. A promoted backup receives
    /// a primary assignment without requiring a new copy. Byte estimates exclude transfer
    /// overhead and may overlap, so the three sizes must not be added together.
    ///
    /// @param member prospective owner
    /// @param copies number of new replicas, including any new primaries
    /// @param primaries number of primary roles taken over from the target
    /// @param liveBytes estimated live bytes of new copies, including keys and file blocks
    /// @param blockBytes estimated block store budget for these copies
    /// @param nativeBytes estimated off-heap budget for these copies
    public record Destination(
            Member member, int copies, int primaries, long liveBytes, long blockBytes, long nativeBytes) {}
}
