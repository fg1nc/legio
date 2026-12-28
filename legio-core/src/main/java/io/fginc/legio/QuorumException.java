package io.fginc.legio;

import io.fginc.legio.api.LegioException;

/**
 * An operation refused because this member sees fewer data members than its map's {@link
 * MapConfig#minClusterSize()}: the cluster is probably split and this member is on the smaller
 * side, or the cluster has not reached that size yet. Nothing was applied. Retry once the members
 * are seen again ({@link LegioMap#hasQuorum()}), or send the operation to a member of the larger side.
 */
public final class QuorumException extends LegioException {

    private final String map;
    private final int required;
    private final int seen;

    /**
     * @param map      the map whose operation was refused
     * @param required its {@link MapConfig#minClusterSize()}
     * @param seen     the data members this member sees, itself included
     * @param read     whether the refused operation was a read
     */
    public QuorumException(String map, int required, int seen, boolean read) {
        super((read ? "Read of " : "Write to ") + map + " refused: this member sees " + seen + " data member"
                + (seen == 1 ? "" : "s") + ", the map needs " + required
                + " (minClusterSize); the cluster may be split and this member on the smaller side");
        this.map = map;
        this.required = required;
        this.seen = seen;
    }

    /// {@return the map whose operation was refused}
    public String map() {
        return map;
    }

    /// {@return the map's {@link MapConfig#minClusterSize()}}
    public int required() {
        return required;
    }

    /// {@return the data members this member saw, itself included}
    public int seen() {
        return seen;
    }
}
