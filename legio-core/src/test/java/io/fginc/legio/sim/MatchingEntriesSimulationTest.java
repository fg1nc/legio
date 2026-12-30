package io.fginc.legio.sim;

import static io.fginc.legio.query.Predicates.and;
import static io.fginc.legio.query.Predicates.equal;
import static io.fginc.legio.query.Predicates.lessThan;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterState;
import io.fginc.legio.EntryEvent;
import io.fginc.legio.EntryPredicate;
import io.fginc.legio.EntryProcessor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapConfig.IndexType;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.NearCacheConfig;
import io.fginc.legio.QuorumException;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.data.DataMessages.BatchRequest;
import io.fginc.legio.internal.data.DataMessages.MapRequest;
import io.fginc.legio.internal.data.MatchMessages.MatchRequest;
import io.fginc.legio.spi.KeyProvider;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * {@code removeAll(predicate)} and {@code executeOnEntries(processor, predicate)}: the same entries with
 * and without an index, a condition that still holds under the lock, what a removal does for listeners,
 * store and near caches, and entries handled once while others write, members come and go, or fall silent.
 */
class MatchingEntriesSimulationTest {

    public record Order(String status, int amount) {}

    /** Entries the counting predicate was tested on; the members share this JVM. */
    private static final AtomicInteger TESTED = new AtomicInteger();

    /** Seeds where members came and went during the run, and where the outcome was unknown. */
    private static final AtomicInteger UNKNOWN = new AtomicInteger();

    /** Seeds where a run that returned saw the primary of a matching entry change. */
    private static final AtomicInteger MOVED = new AtomicInteger();

    /** Seeds where both the reservations and the removal took something. */
    private static final AtomicInteger SHARED = new AtomicInteger();

    /** Entries tested once already: the first test takes simulated time, the one under the lock does not. */
    private static final Set<String> SEEN = ConcurrentHashMap.newKeySet();

    /** What a predicate runs between the choice of an entry and its change. */
    private static final AtomicReference<Runnable> BETWEEN = new AtomicReference<>();

    private static final EntryProcessor<Integer, Integer, Integer> INCREMENT = entry -> {
        entry.setValue(entry.value() + 1);
        return entry.value();
    };

    private static final EntryPredicate<Integer, Integer> EVEN = (k, v) -> k % 2 == 0;

    private static boolean slowly(Object key, Object value) {
        if (SEEN.add(key + "=" + value)) BETWEEN.get().run();
        return true;
    }

    /** "orders" has indexes, "plain" the same entries without. */
    private static final UnaryOperator<LegioConfig.Builder> INDEXED = c -> c.map(
            "orders",
            MapConfig.builder()
                    .index("status", IndexType.HASH)
                    .index("amount", IndexType.SORTED)
                    .build());

    @BeforeEach
    void reset() {
        TESTED.set(0);
        BETWEEN.set(null);
        SEEN.clear();
    }

    private static Order order(int i) {
        return new Order(i % 5 == 0 ? "paid" : "open", i);
    }

    private static Map<Integer, Integer> zeros(int keys) {
        Map<Integer, Integer> all = new HashMap<>();
        for (int i = 0; i < keys; i++) all.put(i, 0);
        return all;
    }

    private static boolean counted() {
        TESTED.incrementAndGet();
        return true;
    }

    @Test
    void theSameEntriesAreChosenWithAndWithoutAnIndexAndOnlyTheIndexSparesTheOthers() {
        try (var sim = Simulation.builder(41).nodes(INDEXED).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            Map<String, Integer> tested = new HashMap<>();
            for (String name : List.of("orders", "plain")) {
                LegioMap<Integer, Order> map = b.map(name);
                for (int i = 0; i < 400; i++) map.set(i, order(i));
                sim.runFor(Duration.ofSeconds(2)); // the members build their indexes

                TESTED.set(0);
                Map<Integer, Integer> closed = map.executeOnEntries(
                        entry -> {
                            entry.setValue(new Order("closed", entry.value().amount()));
                            return entry.value().amount();
                        },
                        and((k, v) -> counted(), equal("status", "paid")));
                tested.put(name, TESTED.get());
                assertEquals(80, closed.size(), name);
                closed.forEach((k, amount) -> assertEquals(k, amount, name));
                assertEquals(80, map.keySet(equal("status", "closed")).size(), name + ": the index follows");

                assertEquals(10, map.removeAll(and(equal("status", "closed"), lessThan("amount", 50))), name);
                assertEquals(0, map.removeAll(equal("status", "none")), name);
                assertEquals(390, map.size(), name);
                assertNull(map.get(45), name);
                assertEquals("open", map.get(46).status(), name);
                assertEquals(390, map.withConsistency(Consistency.ALL).size(), name);
                assertNull(map.withConsistency(Consistency.ALL).get(0), name + ": removed on the backup too");
                assertEquals(80, map.stats().processorRuns(), name);
                assertEquals(10, map.stats().removals(), name);
            }
            assertEquals(160, tested.get("orders"), "each candidate of the index, before and under the lock");
            assertEquals(480, tested.get("plain"), "every entry, then the matching ones under the lock");
        }
    }

    /** An entry that no longer matches when its turn comes stays as the other write left it. */
    @Test
    void theConditionIsTestedAgainRightBeforeTheChange() {
        for (boolean remove : List.of(true, false)) {
            try (var sim = Simulation.builder(42).build()) {
                SimNode a = sim.start();
                SimNode b = sim.start();
                sim.awaitMembers(2, a, b);
                LegioMap<String, Integer> map = a.map("m");
                map.set("k", 1);
                map.set("other", 1);
                AtomicBoolean written = new AtomicBoolean();
                BETWEEN.set(() -> {
                    if (written.compareAndSet(false, true)) map.set("k", 2);
                });
                EntryPredicate<String, Integer> ones = (k, v) -> {
                    if (k.equals("k")) BETWEEN.get().run(); // a write between the choice and the change
                    return v == 1;
                };
                if (remove) {
                    assertEquals(1, map.removeAll(ones));
                    assertNull(map.get("other"));
                } else {
                    assertEquals(
                            Map.of("other", 11),
                            map.executeOnEntries(
                                    e -> {
                                        e.setValue(e.value() + 10);
                                        return e.value();
                                    },
                                    ones));
                }
                assertTrue(written.get());
                assertEquals(2, map.get("k"), "the value of the other write");
            }
        }
    }

    @Test
    void aRemovalIsSeenByListenersStoreAndNearCachesAsASingleOne() {
        SimulatedMapStoreTest.RecordingStore<Integer, Integer> store = new SimulatedMapStoreTest.RecordingStore<>();
        store.put(1_000, 7); // never loaded
        try (var sim = Simulation.builder(43)
                .nodes(c -> c.map(
                        "m",
                        MapConfig.builder()
                                .store(MapStoreConfig.builder(store).build())
                                .nearCache(NearCacheConfig.builder()
                                        .timeToLive(Duration.ZERO)
                                        .build())
                                .build()))
                .build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<Integer, Integer> map = a.map("m");
            LegioMap<Integer, Integer> reader = b.map("m");
            for (int i = 0; i < 10; i++) map.set(i, i);
            for (int i = 0; i < 10; i++) {
                assertEquals(i, reader.get(i));
                assertEquals(i, map.get(i));
            }
            List<EntryEvent<Integer, Integer>> events = new CopyOnWriteArrayList<>();
            reader.addEntryListener(events::add, true);
            int loads = store.loads.get();

            assertEquals(3, map.removeAll((k, v) -> v >= 7));
            for (int i = 7; i < 10; i++) {
                assertNull(map.get(i), "the caller's own near cache");
                assertNull(store.row(i), "deleted from the store");
            }
            assertEquals(7, store.row(1_000), "only the entries in memory are visited");
            sim.await("near cache", () -> reader.get(8) == null, Duration.ofSeconds(10));
            sim.await("events", () -> events.size() == 3, Duration.ofSeconds(10));
            assertEquals(
                    Set.of("REMOVED 7 7", "REMOVED 8 8", "REMOVED 9 9"),
                    events.stream()
                            .map(e -> e.type() + " " + e.key() + " " + e.oldValue())
                            .collect(Collectors.toSet()));

            assertTrue(map.executeOnEntries(
                            e -> {
                                e.setValue(-1);
                                return null;
                            },
                            (k, v) -> k == 3)
                    .isEmpty());
            assertEquals(-1, map.get(3), "the caller's own near cache");
            assertEquals(-1, store.row(3), "written to the store");
            assertTrue(store.loads.get() >= loads);

            store.failing = 1;
            LegioException refused = assertThrows(LegioException.class, () -> map.removeAll((k, v) -> k == 4));
            assertTrue(refused.getMessage().contains("database down"), refused.getMessage());
            store.failing = 0;
            assertEquals(4, map.get(4), "a store that refuses leaves the entry");
        }
    }

    /** Expired entries are not there, and testing an entry does not count as reading it. */
    @Test
    void anExpiredEntryIsNotChosenAndATestDoesNotRenewTheIdleTime() {
        try (var sim = Simulation.builder(44).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<String, Integer> map = a.map("m");
            map.set("stays", 1);
            map.put("short", 1, Duration.ofSeconds(2));
            map.put("idle", 1, Duration.ZERO, Duration.ofSeconds(3));
            sim.runFor(Duration.ofSeconds(2).plusMillis(1));
            assertEquals(0, map.removeAll((k, v) -> v == 2));
            assertEquals(0, map.stats().hits());
            assertEquals(
                    Set.of("stays", "idle"),
                    map.executeOnEntries(e -> 1, (k, v) -> true).keySet());
            sim.runFor(Duration.ofSeconds(1).plusMillis(1));
            assertEquals(1, map.removeAll((k, v) -> true), "idle expired: neither the test nor the processor read it");
        }
    }

    @Test
    void anExceptionLeavesItsEntryAndTheOthersGoOn() {
        try (var sim = Simulation.builder(45).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<Integer, Integer> map = a.map("m");
            map.putAll(zeros(100));
            LegioException processor = assertThrows(
                    LegioException.class,
                    () -> map.executeOnEntries(
                            e -> {
                                if (e.key() < 20) throw new IllegalStateException("key " + e.key());
                                e.setValue(1);
                                return null;
                            },
                            (k, v) -> k < 50));
            assertTrue(processor.getMessage().contains("failed on 20 entries"), processor.getMessage());
            assertTrue(processor.getMessage().contains("30 others ran"), processor.getMessage());
            assertInstanceOf(IllegalStateException.class, processor.getCause());
            assertEquals(10, processor.getSuppressed().length, "a bounded number of causes");
            assertEquals(30, map.keySet((k, v) -> v == 1).size());

            LegioException predicate = assertThrows(LegioException.class, () -> map.removeAll((k, v) -> 10 / k > 0));
            assertInstanceOf(ArithmeticException.class, predicate.getCause());
            assertTrue(predicate.getMessage().contains("failed on 1 entries"), predicate.getMessage());
            assertEquals(90, map.size(), "keys 1 to 10 are gone");
            assertNotNull(map.get(0));
        }
    }

    @Test
    void anEncryptedMapRefusesBeforeSendingAnything() {
        KeyProvider keys = KeyProvider.builder()
                .key("k1", new byte[KeyProvider.KEY_BYTES])
                .current("k1")
                .hmacKey(new byte[KeyProvider.KEY_BYTES])
                .build();
        try (var sim = Simulation.builder(46)
                .nodes(c -> c.keyProvider(keys)
                        .map("m", MapConfig.builder().encrypted(true).build()))
                .build()) {
            SimNode a = sim.start();
            LegioMap<String, String> map = a.map("m");
            map.set("k", "v");
            LegioException refused = assertThrows(LegioException.class, () -> map.removeAll((k, v) -> true));
            assertTrue(refused.getMessage().contains("encrypted"), refused.getMessage());
            assertThrows(LegioException.class, () -> map.executeOnEntries(e -> 1, (k, v) -> true));
            assertEquals("v", map.get("k"));
        }
    }

    /** Without enough members, or read-only, nothing changes and the refusal is plain. */
    @Test
    void aProtectedOrReadOnlyMapRefusesWithoutChangingAnything() {
        try (var sim = Simulation.builder(48)
                .nodes(c -> c.map("m", MapConfig.builder().minClusterSize(2).build()))
                .build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<Integer, Integer> map = a.map("m");
            map.putAll(zeros(50));
            a.membership().setClusterState(ClusterState.PASSIVE);
            LegioException passive = assertThrows(LegioException.class, () -> map.removeAll((k, v) -> true));
            assertFalse(passive instanceof UnknownOutcomeException, passive.toString());
            a.membership().setClusterState(ClusterState.ACTIVE);
            b.shutdown();
            sim.awaitMembers(1, a);
            assertThrows(QuorumException.class, () -> map.removeAll((k, v) -> true));
            assertThrows(QuorumException.class, () -> map.executeOnEntries(INCREMENT, EVEN));
            assertEquals(50, map.size());
        }
    }

    /** More keys in one partition than a member holds at a time, and no request per key. */
    @Test
    void aLargePartitionIsVisitedInPartsWithoutAnyKeySentToTheCaller() {
        try (var sim = Simulation.builder(47)
                .nodes(n -> n.partitionCount(2).backupCount(1))
                .build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<Integer, Integer> map = a.map("m");
            int keys = 50_000;
            map.putAll(zeros(keys));
            AtomicLong others = new AtomicLong();
            AtomicLong matches = new AtomicLong();
            sim.network().observeRequests(bytes -> {
                short type = ByteBuffer.wrap(bytes).getShort();
                if (type == MapRequest.TYPE.id() || type == BatchRequest.TYPE.id()) others.incrementAndGet();
                if (type == MatchRequest.TYPE.id()) matches.incrementAndGet();
            });
            assertTrue(map.executeOnEntries(
                            e -> {
                                e.setValue(e.value() + 1);
                                return null;
                            },
                            EVEN)
                    .isEmpty());
            assertEquals(keys / 2, map.keySet((k, v) -> v == 1).size(), "each one once");
            assertEquals(keys / 2, map.removeAll((k, v) -> v == 1));
            sim.network().observeRequests(bytes -> {});
            assertEquals(keys / 2, map.size());
            assertEquals(0, others.get(), "requests that name keys");
            assertTrue(matches.get() >= 2, "requests: " + matches.get());
        }
    }

    /** Orders are reserved one by one while those still free are removed: never both for one order. */
    @Test
    void concurrentWritesAndRemovalsNeverTakeTheSameEntry() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<Integer, Integer> map = a.map("seats");
            int keys = 300;
            map.putAll(zeros(keys));
            SEEN.clear();
            BETWEEN.set(() -> a.sleep(Duration.ofMillis(1)));
            Set<Integer> reserved = ConcurrentHashMap.newKeySet();
            AtomicLong removed = new AtomicLong(-1);
            AtomicBoolean done = new AtomicBoolean();
            b.run("reserve", () -> {
                LegioMap<Integer, Integer> seats = b.map("seats");
                for (int i = 0; i < keys; i++) {
                    int key = (int) Math.floorMod(i * 7L + sim.seed(), (long) keys);
                    boolean taken = seats.executeOnKey(key, e -> {
                        if (!e.exists() || e.value() != 0) return false;
                        e.setValue(1);
                        return true;
                    });
                    if (taken) reserved.add(key);
                }
                done.set(true);
            });
            c.run(
                    "remove the free ones",
                    () -> removed.set(c.<Integer, Integer>map("seats").removeAll((k, v) -> v == 0 && slowly(k, v))));
            sim.await("both", () -> done.get() && removed.get() >= 0, Duration.ofMinutes(2));
            assertEquals(reserved, map.keySet(), "every reservation is there, and nothing else");
            assertEquals(keys - reserved.size(), removed.get());
            if (removed.get() > 0 && !reserved.isEmpty()) SHARED.incrementAndGet();
        });
        assertTrue(SHARED.get() > Seeds.count() / 2, "seeds where both took something: " + SHARED);
    }

    /** Members join and leave between and during the runs: every matching entry runs once per run. */
    @Test
    void entriesRunOnceWhileTheirPartitionsMove() {
        Seeds.check(b -> b.nodes(n -> n.callTimeout(Duration.ofMillis(200))), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<Integer, Integer> map = a.map("counters");
            int keys = 600;
            map.putAll(zeros(keys));
            SEEN.clear();
            BETWEEN.set(() -> a.sleep(Duration.ofMillis(1)));
            AtomicBoolean moved = new AtomicBoolean();
            AtomicBoolean stop = new AtomicBoolean();
            AtomicBoolean stopped = new AtomicBoolean();
            AtomicInteger runs = new AtomicInteger();
            AtomicInteger unknown = new AtomicInteger();
            AtomicReference<String> wrong = new AtomicReference<>();
            a.run("runs", () -> {
                while (!stop.get()) {
                    Map<Integer, Object> owners = owners(map, keys);
                    try {
                        int visited = map.executeOnEntries(INCREMENT, (k, v) -> k % 2 == 0 && slowly(k, v))
                                .size();
                        if (!owners.equals(owners(map, keys))) moved.set(true);
                        if (visited != keys / 2) wrong.set(visited + " entries in run " + runs);
                        runs.incrementAndGet();
                    } catch (UnknownOutcomeException e) {
                        unknown.incrementAndGet();
                    }
                }
                stopped.set(true);
            });
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 37, 400)));
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            b.shutdown();
            sim.awaitMembers(2, a, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            stop.set(true);
            sim.await("stopped", stopped::get, Duration.ofMinutes(2));
            assertNull(wrong.get());
            assertTrue(runs.get() > 0, "runs: " + runs);
            if (unknown.get() > 0) UNKNOWN.incrementAndGet();
            if (moved.get()) MOVED.incrementAndGet();
            map.forEach((k, v) -> {
                if (k % 2 == 1) {
                    assertEquals(0, v, "key " + k + " does not match");
                } else {
                    assertTrue(
                            v >= runs.get() && v <= runs.get() + unknown.get(),
                            "key " + k + " ran " + v + " times in " + runs + " runs and " + unknown + " unknown");
                }
            });
        });
        int seeds = Seeds.count();
        assertTrue(MOVED.get() > seeds / 2, "seeds where partitions moved during a run: " + MOVED + " of " + seeds);
        assertTrue(UNKNOWN.get() <= seeds / 2, "seeds with an unknown outcome: " + UNKNOWN + " of " + seeds);
        System.getLogger(MatchingEntriesSimulationTest.class.getName())
                .log(System.Logger.Level.INFO, "moved: " + MOVED + ", unknown: " + UNKNOWN + " of " + seeds);
    }

    private static Map<Integer, Object> owners(LegioMap<Integer, Integer> map, int keys) {
        Map<Integer, Object> owners = new HashMap<>();
        for (int i = 0; i < keys; i += 2) owners.put(i, map.ownerOf(i));
        return owners;
    }

    /** A member that got the request and fell silent may have run it: never sent again, and said so. */
    @Test
    void aSilentMemberGivesAnUnknownOutcomeAndNoSecondRun() {
        Seeds.check(b -> b.nodes(n -> n.callTimeout(Duration.ofMillis(500))), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<Integer, Integer> map = a.map("counters");
            int keys = 200;
            map.putAll(zeros(keys));
            b.pause();
            assertThrows(UnknownOutcomeException.class, () -> map.executeOnEntries(INCREMENT, EVEN));
            b.resume();
            sim.runFor(Duration.ofSeconds(5));
            map.forEach((k, v) -> assertTrue(k % 2 == 0 ? v <= 1 : v == 0, "key " + k + " ran " + v + " times"));
        });
    }
}
