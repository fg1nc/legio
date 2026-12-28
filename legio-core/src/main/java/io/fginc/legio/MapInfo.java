package io.fginc.legio;

import java.util.Objects;

/**
 * One map, counted on its primary copies: backups are not counted twice.
 *
 * @param name    the map's name, as given to {@link LegioNode#memberMap(String)}
 * @param entries live entries, as {@link MapStats#entries()}: removed keys not counted, expired entries
 *                not purged yet counted
 * @param bytes   serialized keys and values of those entries; {@link MapStats#memoryBytes()} estimates
 *                the heap instead, copies and removal markers included
 */
public record MapInfo(String name, long entries, long bytes) {

    /// Records the reported statistics for a named map.
    ///
    /// @param name the map's name, as given to [LegioNode#memberMap(String)]
    /// @param entries live entries, as [MapStats#entries()]: removed keys not counted, expired entries not
    ///     purged yet counted
    /// @param bytes serialized keys and values of those entries; [MapStats#memoryBytes()] estimates the
    ///     heap instead, copies and removal markers included
    public MapInfo {
        Objects.requireNonNull(name, "name");
    }
}
