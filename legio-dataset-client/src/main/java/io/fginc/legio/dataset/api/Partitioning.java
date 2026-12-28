package io.fginc.legio.dataset.api;

/**
 * How a shuffle of a {@link KeyedDataset} spreads its records over partitions, by key. Equal keys
 * always land in the same partition: they must have equal serialized forms, as map keys do.
 *
 * <ul>
 *   <li>{@link #likeMaps()}: a key goes to the partition it has in every map of the cluster. The
 *       shuffle has the cluster's partition count, and its partition {@code p} lines up with partition
 *       {@code p} of every map: a join of maps keyed alike, or of a map and such a shuffle, reads
 *       them in place, without shuffling them (see {@link KeyedDataset#join(KeyedDataset)}).</li>
 *   <li>{@link #hash(int)}: a hash of the key's bytes, modulo {@code partitions}. Fewer partitions mean
 *       fewer, larger tasks.</li>
 * </ul>
 *
 * <p>A shuffle without an explicit partitioning keeps the number of partitions of its input; an
 * input read from a map is spread {@link #likeMaps()}.
 */
public final class Partitioning {

    private static final Partitioning LIKE_MAPS = new Partitioning(true, 0);

    private final boolean likeMaps;
    private final int partitions;

    private Partitioning(boolean likeMaps, int partitions) {
        this.likeMaps = likeMaps;
        this.partitions = partitions;
    }

    /// {@return the partitions of the cluster's maps}
    public static Partitioning likeMaps() {
        return LIKE_MAPS;
    }

    /// `partitions` partitions, by a hash of the key's serialized form.
    ///
    /// @param partitions number of destinations for hashed keys
    /// @return a partitioning rule based on the serialized keys
    /// @throws IllegalArgumentException when `partitions` is less than 1
    public static Partitioning hash(int partitions) {
        if (partitions < 1) {
            throw new IllegalArgumentException("A shuffle has at least one partition: " + partitions);
        }
        return new Partitioning(false, partitions);
    }

    /// {@return whether keys go to the partition they have in the maps}
    public boolean isLikeMaps() {
        return likeMaps;
    }

    /// {@return the number of partitions of a {@link #hash} partitioning; 0 for {@link #likeMaps()}, which
    /// has the cluster's}
    public int partitions() {
        return partitions;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Partitioning other && likeMaps == other.likeMaps && partitions == other.partitions;
    }

    @Override
    public int hashCode() {
        return likeMaps ? -1 : partitions;
    }

    @Override
    public String toString() {
        return likeMaps ? "like maps" : "hash(" + partitions + ")";
    }
}
