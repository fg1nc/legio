package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.MapPage;
import io.fginc.legio.internal.data.DataMessages.BatchRequest;
import io.fginc.legio.internal.data.DataMessages.MapRequest;
import io.fginc.legio.internal.data.DataMessages.PageResponse;
import io.fginc.legio.internal.data.DataMessages.ScanResult;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * A map is read page by page, never whole, and {@code putAll} sends its entries grouped by member,
 * each key like a {@code set}: sent again after a lost answer, it writes nothing twice.
 */
class MapPagingSimulationTest {

    private static Map<String, String> entries(int count, String value) {
        Map<String, String> all = new HashMap<>();
        for (int i = 0; i < count; i++) {
            all.put("k" + i, value);
        }
        return all;
    }

    private static short type(byte[] payload) {
        return ByteBuffer.wrap(payload).getShort();
    }

    /** One batch per member, no request per key; every key is set. */
    @Test
    void putAllSendsOneBatchPerMember() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, String> map = a.map("m");
            AtomicLong single = new AtomicLong();
            AtomicLong batches = new AtomicLong();
            sim.network().observeRequests(bytes -> {
                if (type(bytes) == MapRequest.TYPE.id()) single.incrementAndGet();
                if (type(bytes) == BatchRequest.TYPE.id()) batches.incrementAndGet();
            });
            map.putAll(entries(2_000, "v"));
            sim.network().observeRequests(bytes -> {});
            assertEquals(0, single.get(), "requests for a single key");
            assertTrue(batches.get() <= 2, "batches sent to the two other members: " + batches.get());
            assertEquals(2_000, map.size());
            assertEquals(entries(2_000, "v"), new HashMap<>(map));
        });
    }

    private static final UnaryOperator<Simulation.Builder> SHORT_CALLS =
            b -> b.nodes(n -> n.partitionCount(1).backupCount(1).callTimeout(Duration.ofMillis(100)));

    /**
     * The batch of putAll is applied but its answer comes after the call timeout: it is sent again
     * (each key is a set), finds the values it would write and writes nothing, so a listener gets
     * one event per key, and putAll returns normally instead of an unknown outcome.
     */
    @Test
    void putAllSentAgainAfterALostAnswerGivesOneEventPerKey() {
        Seeds.check(SHORT_CALLS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            SimNode client = a.member()
                            .uuid()
                            .equals(a.node().partitions().table().primary(0).uuid())
                    ? b
                    : a;
            LegioMap<String, String> map = client.map("m");
            var recorder = new SimulatedEntryListenerTest.Recorder<String, String>();
            map.addEntryListener(recorder, true);
            AtomicBoolean done = new AtomicBoolean();
            sim.network().latency(Duration.ofMillis(60), Duration.ofMillis(60));
            client.run("writer", () -> {
                map.putAll(entries(3, "A")); // applied at 60 ms, answered at 120 ms: after the 100 ms timeout
                done.set(true);
            });
            sim.runFor(Duration.ofMillis(70));
            sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
            sim.await("putAll returned", done::get, Duration.ofSeconds(5));
            sim.runFor(Duration.ofSeconds(2));
            assertEquals(entries(3, "A"), new HashMap<>(map));
            long events = recorder.events().stream()
                    .filter(e -> "A".equals(e.newValue()))
                    .count();
            assertEquals(3, events, "events setting A: " + recorder.events());
        });
    }

    /**
     * The batch of putAll is held 500 ms on the network, past the call timeout; the batch sent
     * again succeeds, then set(k0, B) is acknowledged. The held batch then reaches the primary: it
     * is late and a newer version is there, so it writes nothing.
     */
    @Test
    void aLatePutAllAttemptDoesNotOverwriteALaterWrite() {
        Seeds.check(SHORT_CALLS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            SimNode client = a.member()
                            .uuid()
                            .equals(a.node().partitions().table().primary(0).uuid())
                    ? b
                    : a;
            LegioMap<String, String> map = client.map("m");
            AtomicBoolean done = new AtomicBoolean();
            sim.network().latency(Duration.ofMillis(500), Duration.ofMillis(500));
            client.run("writer", () -> {
                map.putAll(entries(1, "A"));
                map.set("k0", "B");
                done.set(true);
            });
            sim.runFor(Duration.ofMillis(10));
            sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
            sim.await("putAll and set acknowledged", done::get, Duration.ofSeconds(5));
            sim.runFor(Duration.ofSeconds(2));
            assertEquals("B", map.get("k0"), "the last acknowledged write stays");
        });
    }

    @Test
    void cursorsFollowTheMapAcrossMembersButNeverSwitchMaps() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            // Equal hash codes are not enough to identify a map.
            LegioMap<String, String> source = a.map("été-Aa");
            LegioMap<String, String> same = b.map("été-Aa");
            LegioMap<String, String> other = b.map("été-BB");
            source.putAll(entries(100, "v"));
            other.putAll(entries(100, "v"));
            String cursor = source.page(null, 25).next();
            assertEquals(75, same.page(cursor, 100).items().size());
            assertEquals(
                    75, same.describePage(cursor, 100, entry -> true).items().size());
            assertThrows(IllegalArgumentException.class, () -> other.page(cursor, 100));
            assertThrows(IllegalArgumentException.class, () -> other.describePage(cursor, 100, entry -> true));
            String described = source.describePage(null, 25, entry -> true).next();
            assertEquals(cursor, described);
            assertThrows(IllegalArgumentException.class, () -> same.page("AAAAAAA", 100));
        });
    }

    /** Pages of 23 entries while a third member joins and partitions move: every entry once. */
    @Test
    void pagesReadEveryEntryOnceWhilePartitionsMove() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, String> map = a.map("m");
            map.putAll(entries(1_000, "v"));
            Set<String> seen = new HashSet<>();
            String cursor = null;
            int pages = 0;
            do {
                MapPage<Map.Entry<String, String>> page = map.page(cursor, 23);
                assertTrue(page.items().size() <= 23, "page of " + page.items().size());
                for (Map.Entry<String, String> e : page.items()) {
                    assertTrue(seen.add(e.getKey()), "read twice: " + e.getKey());
                }
                cursor = page.next();
                if (++pages == 5) {
                    sim.start(); // partitions move to it while the reading goes on
                }
            } while (cursor != null);
            assertEquals(entries(1_000, "v").keySet(), seen);
            assertThrows(IllegalArgumentException.class, () -> map.page("not a cursor", 10));
            assertThrows(IllegalArgumentException.class, () -> map.page(null, LegioMap.MAX_PAGE + 1));
        });
    }

    /**
     * Reading the first 50 entries of a map of 8 000 moves at most one page per member, not the
     * whole map from every member.
     */
    @Test
    void theFirstEntriesOfALargeMapMoveOnePagePerMember() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, String> map = a.map("m");
            String value = "x".repeat(100);
            int count = 8_000;
            map.putAll(entries(count, value));
            AtomicLong answered = new AtomicLong();
            sim.network().observeAnswers(bytes -> {
                if (type(bytes) == PageResponse.TYPE.id() || type(bytes) == ScanResult.TYPE.id()) {
                    answered.addAndGet(bytes.length);
                }
            });
            Iterator<Map.Entry<String, String>> it = map.entrySet().iterator();
            for (int i = 0; i < 50; i++) {
                assertEquals(value, it.next().getValue());
            }
            sim.network().observeAnswers(bytes -> {});
            long whole = (long) count * (value.length() + 8);
            assertTrue(
                    answered.get() < whole / 2,
                    "bytes sent by the members: " + answered.get() + ", the whole map is about " + whole);
        });
    }
    /** Counts the entries of one map that the store gives in passes, and the largest number given at once. */
    private static final class CountingStore implements PartitionStore {
        private final InMemoryPartitionStore inner;
        private final AtomicLong visits = new AtomicLong();
        private final AtomicLong largest = new AtomicLong();

        CountingStore(int partitionCount) {
            inner = new InMemoryPartitionStore(partitionCount);
        }

        private void count(String map, long visited) {
            if (!map.equals("m")) return;
            visits.addAndGet(visited);
            largest.accumulateAndGet(visited, Math::max);
        }

        @Override
        public void forEach(int partition, String map, Consumer<StoredEntry> action) {
            long[] visited = {0};
            inner.forEach(partition, map, e -> {
                visited[0]++;
                action.accept(e);
            });
            count(map, visited[0]);
        }

        @Override
        public long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
            long[] visited = {0};
            long next = inner.forEachVersion(partition, map, cursor, limit, v -> {
                visited[0]++;
                action.accept(v);
            });
            count(map, visited[0]);
            return next;
        }

        @Override
        public Versioned get(int partition, String map, byte[] key) {
            return inner.get(partition, map, key);
        }

        @Override
        public void put(int partition, String map, byte[] key, Versioned value) {
            inner.put(partition, map, key, value);
        }

        @Override
        public void forEach(int partition, Consumer<StoredEntry> action) {
            inner.forEach(partition, action);
        }

        @Override
        public void removeIf(int partition, Predicate<StoredEntry> filter) {
            inner.removeIf(partition, filter);
        }

        @Override
        public void removeMap(int partition, String map) {
            inner.removeMap(partition, map);
        }

        @Override
        public void clear(int partition) {
            inner.clear(partition);
        }

        @Override
        public boolean isEmpty(int partition) {
            return inner.isEmpty(partition);
        }

        @Override
        public int liveCount(int partition, String map) {
            return inner.liveCount(partition, map);
        }

        @Override
        public int expiringCount(int partition, String map) {
            return inner.expiringCount(partition, map);
        }

        @Override
        public int removedCount(int partition, String map) {
            return inner.removedCount(partition, map);
        }
    }

    /**
     * Reading a partition page by page visits its entries once, not once per page, whatever reads it: pages
     * of an application, the views of the map, {@code removeAll} with a predicate. No pass holds the
     * partition for more than a thousand entries.
     */
    @Test
    void readingAPartitionByPagesVisitsItsEntriesOnce() {
        int count = 12_000;
        AtomicReference<CountingStore> opened = new AtomicReference<>();
        Seeds.runOne(
                1,
                b -> b.nodes(n -> n.partitionCount(1).partitionStore(partitions -> {
                    opened.set(new CountingStore(partitions));
                    return opened.get();
                })),
                sim -> {
                    SimNode node = sim.start();
                    LegioMap<String, String> map = node.map("m");
                    map.putAll(entries(count, "v"));
                    CountingStore store = opened.get();
                    Map<String, Runnable> readers = new LinkedHashMap<>();
                    readers.put("page", () -> {
                        int read = 0;
                        String cursor = null;
                        do {
                            MapPage<Map.Entry<String, String>> page = map.page(cursor, 100);
                            read += page.items().size();
                            cursor = page.next();
                        } while (cursor != null);
                        assertEquals(count, read);
                    });
                    readers.put("entrySet", () -> assertEquals(entries(count, "v"), new HashMap<>(map)));
                    readers.put("removeAll", () -> map.removeAll((key, value) -> value.equals("other")));
                    readers.forEach((name, reader) -> {
                        store.visits.set(0);
                        store.largest.set(0);
                        reader.run();
                        assertTrue(
                                store.visits.get() <= 2L * count,
                                name + ": " + store.visits + " entries visited to read " + count);
                        assertTrue(store.largest.get() <= 1_000, name + ": " + store.largest + " visited at once");
                    });
                });
    }

    /**
     * Pages read while entries come, change, expire and go, and while a member joins then another one
     * crashes: an entry there from the first page to the last is read once, in the order of the pages of a
     * quiet map.
     */
    @Test
    void entriesThatStayAreReadOnceDuringWritesExpiryAndMoves() {
        Seeds.check(b -> b.nodes(n -> n.partitionCount(3).backupCount(1)), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, String> map = a.map("m");
            SplittableRandom random = new SplittableRandom(sim.seed());
            map.putAll(entries(3_000, "stays"));
            for (int i = 0; i < 300; i++) map.set("dying" + i, "x", Duration.ofMillis(random.nextInt(1, 2_000)));
            List<String> order = new ArrayList<>();
            Set<String> seen = new HashSet<>();
            String cursor = null;
            int pages = 0;
            do {
                MapPage<Map.Entry<String, String>> page = map.page(cursor, 50);
                for (Map.Entry<String, String> e : page.items()) {
                    assertTrue(seen.add(e.getKey()), "read twice: " + e.getKey());
                    if (e.getKey().startsWith("k")) order.add(e.getKey());
                }
                cursor = page.next();
                pages++;
                for (int i = 0; i < 5; i++) {
                    map.set("new" + random.nextInt(400), "x");
                    map.remove("new" + random.nextInt(400));
                    map.set("k" + random.nextInt(3_000), "changed");
                }
                if (pages == 10) sim.start();
                if (pages == 30) {
                    SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                    b.crash();
                }
                sim.runFor(Duration.ofMillis(random.nextInt(60)));
            } while (cursor != null);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            assertEquals(entries(3_000, "").keySet(), new HashSet<>(order));
            List<String> quiet = new ArrayList<>(map.keySet());
            quiet.removeIf(key -> !key.startsWith("k"));
            assertEquals(quiet, order);
        });
    }

    /** A cursor taken before {@code clear} or {@code destroy} goes on in what was written since, and nothing else. */
    @Test
    void aCursorGoesOnAfterAClearedOrDestroyedMap() {
        Seeds.check(b -> b.nodes(n -> n.partitionCount(1).backupCount(1)), sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            for (boolean destroyed : new boolean[] {false, true}) {
                LegioMap<String, String> map = a.map("m");
                map.putAll(entries(2_500, "before"));
                String cursor = map.page(null, 100).next();
                if (destroyed) {
                    assertTrue(a.memberApi().objects().destroy("map", "m"));
                } else {
                    map.clear();
                }
                LegioMap<String, String> again = b.map("m");
                assertEquals(List.of(), again.page(cursor, 100).items());
                again.putAll(entries(2_500, "after"));
                List<Map.Entry<String, String>> all = new ArrayList<>(again.entrySet());
                List<Map.Entry<String, String>> rest = new ArrayList<>();
                for (String at = cursor; at != null; ) {
                    MapPage<Map.Entry<String, String>> page = again.page(at, 700);
                    rest.addAll(page.items());
                    at = page.next();
                }
                assertEquals(all.subList(100, 2_500), rest);
                again.clear();
            }
        });
    }
}
