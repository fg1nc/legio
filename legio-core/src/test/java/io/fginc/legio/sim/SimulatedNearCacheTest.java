package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.AffinityKey;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.NearCacheConfig;
import io.fginc.legio.NearCacheStats;
import io.fginc.legio.QuorumException;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.query.Predicates;
import io.fginc.legio.spi.KeyProvider;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * Near caches on simulated nodes: what invalidates them (writes elsewhere, clear, expiry, entry
 * processors), what bypasses them (strong reads, queries), encrypted maps and affinity keys; and,
 * over many seeds, concurrent writers and near-cached readers through crashes and migrations:
 * every cached value ends up matching the map, with no time to live to fall back on.
 */
class SimulatedNearCacheTest {

    private static final AtomicLong HITS = new AtomicLong();
    private static final AtomicLong MISSES = new AtomicLong();
    private static final AtomicLong RESETS = new AtomicLong();

    /** Near cache without time to live: only the invalidations keep it right. */
    private static final NearCacheConfig NO_SAFETY_NET =
            NearCacheConfig.builder().timeToLive(Duration.ZERO).build();

    private static UnaryOperator<LegioConfig.Builder> nearCached(String... maps) {
        return b -> {
            for (String map : maps) {
                b.map(map, MapConfig.builder().nearCache(NO_SAFETY_NET).build());
            }
            return b;
        };
    }

    private static void await(Simulation sim, String what, Supplier<Boolean> condition) {
        sim.await(what, condition::get, Duration.ofSeconds(10));
    }

    /**
     * Reads {@code key} until the near cache answers: it forgets what it read while its subscription, opened by
     * the first read, is still learning where the stream of each partition stands.
     */
    private static <K, V> void awaitHit(Simulation sim, LegioMap<K, V> map, K key, V value) {
        await(sim, "near cache hit", () -> {
            assertEquals(value, map.get(key));
            return map.nearCacheStats().hits() > 0;
        });
    }

    @Test
    void everyKindOfChangeElsewhereInvalidatesTheReadersCopy() {
        try (var sim = Simulation.builder(11).nodes(nearCached("m")).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, Integer> reader = a.map("m");
            LegioMap<String, Integer> writer = b.map("m");

            writer.put("k", 1);
            assertEquals(1, reader.get("k"));
            assertEquals(1, reader.get("k"));
            assertTrue(reader.containsKey("k"));
            NearCacheStats stats = reader.nearCacheStats();
            assertEquals(2, stats.hits());
            assertEquals(1, stats.misses());
            assertEquals(1, stats.entries());

            writer.put("k", 2);
            await(sim, "update", () -> Integer.valueOf(2).equals(reader.get("k")));
            writer.executeOnKey("k", e -> {
                e.setValue(e.value() * 10);
                return null;
            });
            await(sim, "entry processor", () -> Integer.valueOf(20).equals(reader.get("k")));
            writer.executeOnEntries(e -> {
                e.setValue(e.value() + 1);
                return null;
            });
            await(sim, "processor on every entry", () -> Integer.valueOf(21).equals(reader.get("k")));
            writer.remove("k");
            await(sim, "removal", () -> reader.get("k") == null);

            writer.put("x", 1);
            writer.put("y", 2);
            assertEquals(1, reader.get("x"));
            assertEquals(2, reader.get("y"));
            c.<String, Integer>map("m").clear();
            await(sim, "clear", () -> reader.get("x") == null && reader.get("y") == null);
            assertTrue(reader.nearCacheStats().partitionResets() > 0, "clear resets partitions");

            writer.put("short", 5, Duration.ofSeconds(2));
            assertEquals(5, reader.get("short"));
            await(sim, "expiry", () -> reader.get("short") == null);

            writer.put("shortened", 6);
            assertEquals(6, reader.get("shortened"));
            assertEquals(6, reader.get("shortened"));
            assertTrue(writer.setTtl("shortened", Duration.ofSeconds(2)));
            await(sim, "shorter lifetime", () -> reader.get("shortened") == null);
            // A longer lifetime leaves the copies alone: they are read again when they run out.
            writer.put("lengthened", 7, Duration.ofSeconds(5));
            assertEquals(7, reader.get("lengthened"));
            sim.runFor(Duration.ofSeconds(1));
            assertEquals(7, reader.get("lengthened"));
            long invalidations = reader.nearCacheStats().invalidations();
            assertTrue(writer.setTtl("lengthened", Duration.ofMinutes(10)));
            sim.runFor(Duration.ofSeconds(2));
            assertEquals(invalidations, reader.nearCacheStats().invalidations());
            sim.runFor(Duration.ofSeconds(10));
            assertEquals(7, reader.get("lengthened"));
            // Through its own JVM, the copy is dropped at once.
            assertTrue(reader.setTtl("lengthened", Duration.ofMillis(1)));
            sim.runFor(Duration.ofMillis(5));
            assertNull(reader.get("lengthened"));

            assertTrue(reader.nearCacheStats().invalidations() >= 4, reader.nearCacheStats()::toString);
            assertEquals(NearCacheStats.EMPTY, a.map("plain").nearCacheStats(), "a map without near cache");
        }
    }

    @Test
    void aRemoteReadCannotExtendTheMapsLifetimeEvenWithoutInvalidations() {
        var cache = NearCacheConfig.builder()
                .invalidateOnChange(false)
                .timeToLive(Duration.ofMinutes(1))
                .build();
        var config = MapConfig.builder()
                .nearCache(cache)
                .timeToLive(Duration.ofMillis(800))
                .maxIdle(Duration.ofMillis(600))
                .build();
        try (var sim = Simulation.builder(11)
                .nodes(b -> b.partitionCount(1).backupCount(1).map("m", config))
                .build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            SimNode primary = a.node().partitions().isPrimary(0) ? a : b;
            LegioMap<String, Integer> writer = primary.map("m");
            LegioMap<String, Integer> reader = (primary == a ? b : a).map("m");
            writer.put("explicit", 1, Duration.ofMillis(400));
            writer.put("default", 2);
            writer.put("idle", 3, Duration.ZERO);
            sim.runFor(Duration.ofMillis(300));
            assertEquals(1, reader.get("explicit"));
            assertEquals(2, reader.get("default"));
            assertEquals(3, reader.get("idle"));
            assertEquals(1, reader.get("explicit"));
            assertEquals(1, reader.nearCacheStats().hits());

            sim.runFor(Duration.ofMillis(150));
            assertNull(reader.get("explicit"));
            assertEquals(2, reader.get("default"));
            sim.runFor(Duration.ofMillis(400));
            assertFalse(reader.containsKey("default"));
            assertEquals(3, reader.get("idle"));
            sim.runFor(Duration.ofMillis(100));
            assertNull(reader.get("idle"));
            assertEquals(3, reader.nearCacheStats().expirations());
        }
    }

    @Test
    void readYourWritesStrongReadsAndQueriesGoToTheMembers() {
        try (var sim = Simulation.builder(12).nodes(nearCached("m")).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<String, Integer> onA = a.map("m");
            onA.put("k", 1);
            assertEquals(1, onA.get("k"));
            onA.put("k", 2);
            assertEquals(2, onA.get("k"), "a write through this JVM drops its own copy at once");
            long misses = onA.nearCacheStats().misses();
            assertEquals(2, onA.withConsistency(Consistency.QUORUM).get("k"));
            assertEquals(2, onA.withConsistency(Consistency.ALL).get("k"));
            assertEquals(2, onA.withConsistency(Consistency.ONE).get("k"));
            assertEquals(misses, onA.nearCacheStats().misses(), "strong reads never count here");

            // Another JVM's write, seen by a query at once, by the near cache once invalidated.
            b.<String, Integer>map("m").put("k", 3);
            assertEquals(List.of(3), List.copyOf(onA.values(Predicates.all())));
            await(sim, "invalidated", () -> Integer.valueOf(3).equals(onA.get("k")));
        }
    }

    record OrderLine(String order, int line) implements AffinityKey {
        @Override
        public Object affinityKey() {
            return order;
        }
    }

    @Test
    void encryptedMapsAndAffinityKeys() {
        Random random = new Random(60);
        byte[] key = new byte[KeyProvider.KEY_BYTES];
        byte[] hmac = new byte[KeyProvider.KEY_BYTES];
        random.nextBytes(key);
        random.nextBytes(hmac);
        KeyProvider keys =
                KeyProvider.builder().key("k1", key).current("k1").hmacKey(hmac).build();
        UnaryOperator<LegioConfig.Builder> nodes = c -> c.keyProvider(keys)
                .map(
                        "secrets",
                        MapConfig.builder()
                                .encrypted(true)
                                .nearCache(NO_SAFETY_NET)
                                .build())
                .map("lines", MapConfig.builder().nearCache(NO_SAFETY_NET).build());
        try (var sim = Simulation.builder(13).nodes(nodes).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<String, String> secrets = a.map("secrets");
            b.<String, String>map("secrets").put("alice", "s3cret");
            awaitHit(sim, secrets, "alice", "s3cret");
            b.<String, String>map("secrets").put("alice", "changed");
            await(sim, "encrypted invalidation", () -> "changed".equals(secrets.get("alice")));

            LegioMap<OrderLine, Integer> lines = a.map("lines");
            OrderLine line = new OrderLine("o-1", 1);
            b.<OrderLine, Integer>map("lines").put(line, 10);
            awaitHit(sim, lines, line, 10);
            b.<OrderLine, Integer>map("lines").put(line, 11);
            await(sim, "affinity key invalidation", () -> Integer.valueOf(11).equals(lines.get(line)));
        }
    }

    /**
     * Two writers raise their keys' values while two near-cached readers read them in a loop, and a
     * member crashes at an instant drawn from the seed. Once the writers are done and the cluster
     * has its copies back, every reader's {@code get} matches a {@code QUORUM} read of the map for
     * every key, without any time to live: no outdated value survived an invalidation, a lost
     * event, or a change of primary.
     */
    @Test
    void cachedValuesConvergeToTheMapThroughACrash() {
        Seeds.check(b -> b.nodes(nearCached("m")), sim -> run(sim, false));
        report("crash: near cache hits " + HITS.get() + ", misses " + MISSES.get() + ", partition resets "
                + RESETS.get());
    }

    /** The same while a member joins and another leaves: partitions migrate under the readers. */
    @Test
    void cachedValuesConvergeToTheMapThroughMigrations() {
        Seeds.check(b -> b.nodes(nearCached("m")), sim -> run(sim, true));
    }

    /** Keys whose near-cached read differs from a {@code QUORUM} read, on each node. */
    private static List<String> mismatches(List<SimNode> nodes, List<String> keys) {
        List<String> found = new ArrayList<>();
        for (SimNode node : nodes) {
            LegioMap<String, Integer> map = node.map("m");
            for (String key : keys) {
                Integer expected;
                Integer cached;
                try {
                    expected = map.withConsistency(Consistency.QUORUM).get(key);
                    cached = map.get(key);
                } catch (LegioException e) {
                    found.add(node + " " + key + ": " + e.getMessage()); // copies still moving
                    continue;
                }
                if (expected == null ? cached != null : !expected.equals(cached)) {
                    found.add(node + " " + key + " (partition " + map.partitionOf(key) + "): " + cached + " instead of "
                            + expected);
                }
            }
        }
        return found;
    }

    /**
     * A network split: each side takes over the other's partitions and writes; the reader, on one
     * side, caches what its side holds. Once the split heals and the copies are merged (latest write
     * wins), no value of the losing side stays in its near cache, without any time to live.
     */
    @Test
    void noValueOfTheLosingSideSurvivesAHealedSplit() {
        Seeds.check(b -> b.nodes(nearCached("m")), sim -> {
            List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start(), sim.start());
            sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            SimNode reader = nodes.get(0);
            List<SimNode> readerSide = List.of(nodes.get(0), nodes.get(1));
            List<SimNode> otherSide = List.of(nodes.get(2), nodes.get(3));
            List<String> keys = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                keys.add("k" + i);
                reader.<String, Integer>map("m").put("k" + i, 0);
            }
            sim.partition(readerSide, otherSide);
            sim.awaitMembers(2, readerSide.toArray(SimNode[]::new));
            sim.awaitMembers(2, otherSide.toArray(SimNode[]::new));
            LegioMap<String, Integer> near = reader.map("m");
            LegioMap<String, Integer> other = otherSide.getFirst().map("m");
            LegioMap<String, Integer> neighbour = readerSide.get(1).map("m");
            for (int i = 0; i < keys.size(); i++) {
                String key = keys.get(i);
                try {
                    neighbour.put(key, 1); // the reader's side
                    near.get(key); // cached
                    if (i % 2 == 0) {
                        other.put(key, 2); // later: wins the merge for half the keys
                    }
                } catch (RuntimeException e) {
                    // a side without a copy of the partition yet
                }
            }
            sim.heal();
            sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, reader, Redundancy.SAFE);
            try {
                sim.await(
                        "near cache matches the merged map",
                        () -> mismatches(List.of(reader), keys).isEmpty(),
                        Duration.ofSeconds(60));
            } catch (AssertionError e) {
                throw new AssertionError("outdated near cache entries: " + mismatches(List.of(reader), keys), e);
            }
        });
    }

    /** A near-cached map that protects its reads: at least 3 members seen. */
    private static final UnaryOperator<Simulation.Builder> QUORUM_READS = b -> b.nodes(c -> c.map(
            "m",
            MapConfig.builder()
                    .nearCache(NO_SAFETY_NET)
                    .minClusterSize(3)
                    .quorumOn(MapConfig.QuorumOn.READS)
                    .build()));

    /**
     * A map that protects its reads: the reader cut away from the majority gets a
     * {@link QuorumException} instead of its cached copies, and after the heal reads what the
     * majority wrote meanwhile.
     */
    @Test
    void aReaderWithoutQuorumIsRefusedItsCachedCopies() {
        Seeds.check(QUORUM_READS, SimulatedNearCacheTest::readerCutAway);
    }

    /**
     * The reader, alone, claims partitions it holds nothing of, the last time just before the heal;
     * the majority's primaries keep a lower epoch and never get a copy from it. Its epoch must still
     * reach them: else the reader's near cache follows an epoch no primary answers in, and caches
     * nothing of these partitions any more.
     */
    @Test
    void theReadersCacheResumesAfterItAloneClaimedPartitionsItHeldNothingOf() {
        Seeds.runOne(20261224190L, QUORUM_READS, SimulatedNearCacheTest::readerCutAway);
    }

    private static void readerCutAway(Simulation sim) {
        List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start(), sim.start());
        sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        SimNode reader = nodes.get(0);
        List<SimNode> majority = nodes.subList(1, 4);
        LegioMap<String, Integer> near = reader.map("m");
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            keys.add("k" + i);
            near.put("k" + i, 0);
            assertEquals(0, near.get("k" + i));
        }
        assertTrue(near.nearCacheStats().entries() > 0, "cached before the split");

        sim.partition(List.of(reader), majority);
        sim.awaitMembers(1, reader);
        sim.awaitMembers(3, majority.toArray(SimNode[]::new));
        for (String key : keys) {
            assertThrows(QuorumException.class, () -> near.get(key), "no hit without quorum");
            assertThrows(QuorumException.class, () -> near.containsKey(key));
        }
        assertEquals(0, near.nearCacheStats().entries());
        LegioMap<String, Integer> other = majority.getFirst().map("m");
        for (String key : keys) {
            other.put(key, 1);
        }

        sim.heal();
        sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, reader, Redundancy.SAFE);
        for (String key : keys) {
            assertEquals(1, near.get(key), key);
            assertEquals(1, near.get(key), key);
        }
        assertTrue(near.nearCacheStats().entries() > 0, "cached again after the heal");
    }

    private static void report(String text) {
        System.getLogger(SimulatedNearCacheTest.class.getName()).log(System.Logger.Level.INFO, text);
    }

    private static void run(Simulation sim, boolean graceful) {
        List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start(), sim.start()));
        sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        int keys = 8;
        int writes = 40;
        List<String> allKeys = new ArrayList<>();
        AtomicInteger writersDone = new AtomicInteger();
        AtomicBoolean stop = new AtomicBoolean();
        List<SimNode> writers = List.of(nodes.get(0), nodes.get(1));
        for (int w = 0; w < writers.size(); w++) {
            SimNode writer = writers.get(w);
            String prefix = "w" + w + "-";
            for (int k = 0; k < keys; k++) {
                allKeys.add(prefix + k);
            }
            LegioMap<String, Integer> map = writer.map("m");
            writer.run("writes", () -> {
                for (int i = 1; i <= writes; i++) {
                    try {
                        map.put(prefix + (i % keys), i);
                    } catch (RuntimeException e) {
                        // no primary in time
                    }
                }
                writersDone.incrementAndGet();
            });
        }
        List<SimNode> readers = List.of(nodes.get(1), nodes.get(2));
        Map<SimNode, Long> reads = new HashMap<>();
        for (SimNode reader : readers) {
            LegioMap<String, Integer> map = reader.map("m");
            reader.run("reads", () -> {
                long n = 0;
                while (!stop.get()) {
                    for (String key : allKeys) {
                        try {
                            map.get(key);
                            n++;
                        } catch (RuntimeException e) {
                            // no primary in time
                        }
                    }
                    try {
                        reader.node().pause(Duration.ofMillis(3));
                    } catch (InterruptedException e) {
                        return;
                    }
                }
                synchronized (reads) {
                    reads.put(reader, n);
                }
            });
        }
        sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 6000) * 1000L));
        List<SimNode> alive;
        if (graceful) {
            SimNode joiner = sim.start();
            nodes.getLast().shutdown();
            alive = List.of(nodes.get(0), nodes.get(1), nodes.get(2), joiner);
        } else {
            nodes.getLast().crash();
            alive = nodes.subList(0, 3);
        }
        sim.await("writers done", () -> writersDone.get() == writers.size(), Duration.ofMinutes(2));
        sim.awaitMembers(alive.size(), alive.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        stop.set(true);
        sim.await(
                "readers done",
                () -> {
                    synchronized (reads) {
                        return reads.size() == readers.size();
                    }
                },
                Duration.ofMinutes(1));

        List<SimNode> checked = List.of(nodes.get(0), nodes.get(1), nodes.get(2));
        try {
            sim.await(
                    "near caches match the map",
                    () -> mismatches(checked, allKeys).isEmpty(),
                    Duration.ofSeconds(30));
        } catch (AssertionError e) {
            throw new AssertionError("outdated near cache entries: " + mismatches(checked, allKeys), e);
        }
        // Reads with nothing left to invalidate stay hits: the comparison above did not refill them.
        assertEquals(List.of(), mismatches(checked, allKeys));
        for (SimNode reader : readers) {
            NearCacheStats stats = reader.<String, Integer>map("m").nearCacheStats();
            assertTrue(stats.hits() > 0, reader + ": " + stats);
            HITS.addAndGet(stats.hits());
            MISSES.addAndGet(stats.misses());
            RESETS.addAndGet(stats.partitionResets());
        }
    }
}
