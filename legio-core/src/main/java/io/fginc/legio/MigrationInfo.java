package io.fginc.legio;

import java.util.Objects;

/**
 * A partition copy in transfer: {@code target} is a replica of {@code partition} whose copy is
 * {@link ReplicaState#SYNCING}, pulling the data of the other copies. As a primary, it serves the
 * partition once every other copy answered (or half a call timeout passed).
 */
public record MigrationInfo(int partition, Member target) {

    /// Describes a partition transfer to the specified target member.
    ///
    /// @param partition partition whose data is being copied
    /// @param target member receiving the replica
    public MigrationInfo {
        Objects.requireNonNull(target, "target");
    }
}
