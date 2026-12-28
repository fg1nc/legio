package io.fginc.legio;

import java.util.Objects;

/**
 * Whether the maps of one setting have their quorum on the reporting member: one per map name or
 * pattern given a {@link MapConfig#minClusterSize()} in {@link LegioConfig#maps()}.
 *
 * @param maps           the map name or pattern ({@code cache-*}) the setting was given for
 * @param minClusterSize data members the maps need
 * @param on             the operations refused without quorum
 * @param dataMembers    data members the reporting member sees, itself included
 */
public record QuorumInfo(String maps, int minClusterSize, MapConfig.QuorumOn on, int dataMembers) {

    /// Reports the quorum requirement for a set of maps and the operations it protects.
    ///
    /// @param maps the map name or pattern (`cache-*`) the setting was given for
    /// @param minClusterSize data members the maps need
    /// @param on the operations refused without quorum
    /// @param dataMembers data members the reporting member sees, itself included
    public QuorumInfo {
        Objects.requireNonNull(maps, "maps");
        Objects.requireNonNull(on, "on");
    }

    /// {@return whether the reporting member sees enough data members to serve the protected operations}
    public boolean present() {
        return dataMembers >= minClusterSize;
    }
}
