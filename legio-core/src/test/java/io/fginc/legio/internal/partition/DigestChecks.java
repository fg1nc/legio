package io.fginc.legio.internal.partition;

import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.PartitionStore;
import java.util.ArrayList;
import java.util.List;

/** Compares the digests a store keeps up to date with those of its entries, all read again. */
public final class DigestChecks {

    private DigestChecks() {}

    /** Computes the digests of every partition: from now on each change must keep them exact. */
    public static void follow(TrackedStore store, int partitionCount) {
        for (int p = 0; p < partitionCount; p++) {
            scan(store, p, false, () -> {});
        }
    }

    /** Fails when the digests of a partition are not those of its entries; a partition without digests passes. */
    public static void check(TrackedStore store, int partitionCount, String where) {
        List<Integer> wrong = new ArrayList<>();
        for (int p = 0; p < partitionCount; p++) {
            byte[] known = store.digests(p);
            if (known != null && !java.util.Arrays.equals(known, compute(store, p))) wrong.add(p);
        }
        if (!wrong.isEmpty())
            throw new AssertionError("Digests that do not match the entries: " + wrong + ", " + where);
    }

    /** The digests of the partition, entry by entry. */
    public static byte[] compute(PartitionStore store, int partition) {
        RangeDigests digests = new RangeDigests();
        store.forEachVersion(partition, v -> digests.replace(v.map(), v.key(), null, v));
        return digests.bytes();
    }

    /** The leaves of the partition's tree, values included, entry by entry. */
    public static byte[] leaves(PartitionStore store, int partition) {
        List<MerkleTree.Item> items = new ArrayList<>();
        store.forEach(partition, e -> items.add(MerkleTree.Item.of(e)));
        return new MerkleTree(items).leaves();
    }

    /** What a scan found: the digests, and the leaves when it read the values. */
    public record Found(byte[] digests, byte[] leaves, int reads) {}

    /** Scans the partition, {@code between} running each time the lock is free. */
    public static Found scan(TrackedStore store, int partition, boolean values, Runnable between) {
        PartitionScan scan = store.scan(partition, values);
        try {
            int reads = 1;
            while (!scan.read()) {
                between.run();
                scan.hash();
                between.run();
                reads++;
            }
            return new Found(scan.digests(), values ? scan.tree().leaves() : null, reads);
        } finally {
            store.close(partition);
        }
    }

    /** The digests the store keeps, {@code null} when it knows it has none. */
    public static byte[] known(TrackedStore store, int partition) {
        return store.digests(partition);
    }

    /** The version as the digests see it, for a test that changes one field at a time. */
    public static byte[] of(List<EntryVersion> entries) {
        RangeDigests digests = new RangeDigests();
        for (EntryVersion v : entries) digests.replace(v.map(), v.key(), null, v);
        return digests.bytes();
    }
}
