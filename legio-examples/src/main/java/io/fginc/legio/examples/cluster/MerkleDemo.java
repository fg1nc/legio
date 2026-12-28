package io.fginc.legio.examples.cluster;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Predicate;

/** Lose a local entry without any membership event. Only periodic repair can bring it back. */
public final class MerkleDemo {
    private MerkleDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("merkle");
    }

    public static void run(DemoOutput out) {
        try (var cluster = DemoCluster.withSlots(2)) {
            var left = new DemoStore();
            var right = new DemoStore();
            var a = start(cluster, 0, left);
            var b = start(cluster, 1, right);
            cluster.awaitMembers(2, a, b);
            var info = DemoCluster.awaitRedundancy(a, Redundancy.SAFE);
            var backup = info.partitions().getFirst().backups().contains(a.localMember()) ? left : right;
            var map = a.<Integer, String>memberMap("orders");
            for (int i = 0; i < 100; i++) map.set(i, "paid-" + i);
            out.step("Both stores have 100 entries. Forget one on the backup.");
            Expect.that(backup.loseOne() == 99, "one entry missing");
            out.step("Wait for a Merkle exchange without reading the map");
            Await.until("backup restored", () -> backup.size() == 100);
            Expect.that(left.size() == 100 && right.size() == 100, "both copies restored");
            out.printf("Entries after repair: %d and %d", left.size(), right.size());
        }
    }

    private static LegioNode start(DemoCluster cluster, int slot, DemoStore store) {
        return cluster.start(
                slot, b -> b.partitionCount(1).partitionStore(n -> store).antiEntropyInterval(Duration.ofMillis(250)));
    }

    /** Tiny store for this single partition. The demo can remove a copy outside the map API. */
    private static final class DemoStore implements PartitionStore {
        private final List<StoredEntry> entries = new ArrayList<>();

        synchronized int loseOne() {
            entries.removeFirst();
            return entries.size();
        }

        synchronized int size() {
            return entries.size();
        }

        @Override
        public synchronized Versioned get(int p, String map, byte[] key) {
            for (var e : entries) if (e.map().equals(map) && Arrays.equals(e.key(), key)) return e.value();
            return null;
        }

        @Override
        public synchronized void put(int p, String map, byte[] key, Versioned value) {
            remove(p, map, key);
            entries.add(new StoredEntry(map, key, value));
        }

        @Override
        public synchronized void forEach(int p, Consumer<StoredEntry> action) {
            entries.forEach(action);
        }

        @Override
        public synchronized void forEach(int p, String map, Consumer<StoredEntry> action) {
            entries.stream().filter(e -> e.map().equals(map)).forEach(action);
        }

        @Override
        public synchronized void removeIf(int p, Predicate<StoredEntry> filter) {
            entries.removeIf(filter);
        }

        @Override
        public void removeMap(int p, String map) {
            removeIf(p, e -> e.map().equals(map));
        }

        @Override
        public synchronized void clear(int p) {
            entries.clear();
        }

        @Override
        public synchronized boolean isEmpty(int p) {
            return entries.isEmpty();
        }
    }
}
