package io.fginc.legio.internal.data;

import io.fginc.legio.internal.data.Maps.KeyValue;
import io.fginc.legio.spi.EntryVersion;
import java.util.List;
import java.util.function.Consumer;

/** Reads the partitions this node is primary for, for code that runs next to the data. */
public interface LocalPartitions {

    /**
     * The live entries of {@code map} in {@code partition}, copied under the partition lock, or
     * {@code null} when this node is not the partition's primary. Removal markers and expired entries are left out.
     */
    List<KeyValue> primaryEntries(String map, int partition);

    /** As {@link #primaryEntries(String, int)}, for the stored keys of {@code keys} only. */
    List<KeyValue> primaryEntries(String map, int partition, List<byte[]> keys);

    /**
     * Gives the version of every stored entry, removal markers included, under the partition lock. Returns
     * {@code false}, without a call, when this node does not serve the partition.
     */
    boolean primaryVersions(String map, int partition, Consumer<EntryVersion> visitor);
}
