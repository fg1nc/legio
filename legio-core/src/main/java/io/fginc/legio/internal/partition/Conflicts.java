package io.fginc.legio.internal.partition;

import io.fginc.legio.spi.Versioned;

/**
 * Settles two copies of an entry for the maps that have their own rule instead of "the latest
 * write wins" ({@link Versioned#supersedes}). Every place that reconciles copies asks it first:
 * the pull of a partition's copies, a hand-off, the comparison of copies, the read repair. A
 * primary's write to its backups is not a conflict and does not ask.
 */
public interface Conflicts {

    /** No map has its own rule. */
    Conflicts NONE = new Conflicts() {
        @Override
        public boolean resolves(String map) {
            return false;
        }

        @Override
        public Versioned resolve(int partition, String map, byte[] key, Versioned current, Versioned incoming) {
            throw new IllegalStateException("No conflict resolver for " + map);
        }
    };

    /** Whether {@code map} settles its conflicts by {@link #resolve}; cheap, called for every entry merged. */
    boolean resolves(String map);

    /**
     * The version this copy keeps: {@code current}, {@code incoming} or a merged one. Only for a map
     * that {@link #resolves}. Called with the partition lock held; may write to the partition (a
     * write-behind queue entry).
     *
     * @param current this copy's version, {@code null} when it has none
     */
    Versioned resolve(int partition, String map, byte[] key, Versioned current, Versioned incoming);
}
