package io.fginc.legio;

/// A timestamped observation, never a reusable authorization to shut down.
///
/// @param phase current stage of the operation
/// @param partitions number of copies still held here, including hand-offs
/// @param blocks number of local file blocks still held
/// @param blockBytes bytes still held in the local block store
/// @param checkedAt time of the observation in epoch milliseconds
/// @param reason why progress is blocked, or an empty string
public record MaintenanceStatus(
        Phase phase, int partitions, long blocks, long blockBytes, long checkedAt, String reason) {
    /// Lifecycle of a member undergoing planned maintenance.
    public enum Phase {
        /// Participating in normal placement.
        ACTIVE,
        /// Locally refusing writes while checking the remaining cluster.
        PREPARING,
        /// Excluded from placement and transferring data.
        DRAINING,
        /// Waiting for an outstanding confirmation or operator intervention.
        BLOCKED,
        /// All confirmations succeeded at the observation time. Shutdown will check again.
        READY
    }
}
