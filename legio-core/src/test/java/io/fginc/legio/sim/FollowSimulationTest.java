package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryPredicate;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapConfig.QuorumOn;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.Registration;
import io.fginc.legio.query.Predicates;
import io.fginc.legio.querycache.QueryCache;
import io.fginc.legio.querycache.QueryCache.State;
import io.fginc.legio.spi.KeyProvider;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Followed maps and the views made of them, over many seeds: a view opened at any moment ends up equal to
 * what the map holds, says when it may not be, and never goes back in time while no member fails.
 */
class FollowSimulationTest {

    private static final short SUBSCRIBE = 90;
    private static final short RENEW = 99;
    private static final short EVENTS = 92;
    private static final short EVENTS_ACK = 93;
    private static final short LOAD = 122;
    private static final short LOAD_ANSWER = 123;

    /** The values of a key only grow: two out of three match. */
    private static final EntryPredicate<String, Integer> SOME = (key, value) -> value % 3 != 0;

    private static final Duration SOON = Duration.ofSeconds(60);

    /** Members of the usual size; a lite one, last, holds nothing: its primaries are always remote. */
    private record Cluster(Simulation sim, List<SimNode> data, SimNode lite) {}

    private static UnaryOperator<Simulation.Builder> withLite(UnaryOperator<LegioConfig.Builder> nodes) {
        return b -> b.mapsOnly().nodes(nodes).node("node-4", c -> c.liteMember(true));
    }

    private static Cluster cluster(Simulation sim) {
        List<SimNode> data = List.of(sim.start(), sim.start(), sim.start());
        SimNode lite = sim.start();
        sim.awaitMembers(4, data.get(0), data.get(1), data.get(2), lite);
        SimulatedClusterTest.awaitRedundancy(sim, data.getFirst(), Redundancy.SAFE);
        return new Cluster(sim, data, lite);
    }

    private static short type(byte[] message) {
        return ByteBuffer.wrap(message).getShort();
    }

    /**
     * The latest views, more than one scenario opens. A view its scenario no longer reads must not be found
     * unreachable while the simulation runs: it would be closed from a real thread, in the middle of a step.
     */
    private static final ArrayDeque<QueryCache<?, ?>> KEPT = new ArrayDeque<>();

    static QueryCache<String, Integer> view(String name, int maxEntries, QueryCache.Source<String, Integer> s) {
        QueryCache<String, Integer> view = QueryCache.open(name, maxEntries, s);
        synchronized (KEPT) {
            KEPT.addLast(view);
            if (KEPT.size() > 8) KEPT.removeFirst();
        }
        return view;
    }

    private static QueryCache<String, Integer> view(SimNode node) {
        LegioMap<String, Integer> map = node.map("m");
        return view("view", 100_000, follower -> map.follow(SOME, follower));
    }

    /** What the map holds that matches, read on one member once nothing moves. */
    private static Map<String, Integer> matching(SimNode node) {
        Map<String, Integer> matching = new TreeMap<>();
        for (var e : node.<String, Integer>map("m").entrySet()) {
            if (e.getValue() % 3 != 0) matching.put(e.getKey(), e.getValue());
        }
        return matching;
    }

    private static void awaitReady(Simulation sim, QueryCache<?, ?> view) {
        sim.await("a view ready", () -> view.state() == State.READY, SOON);
    }

    /** The view is ready and equal to the map, once the last changes had time to arrive. */
    private static void assertSame(Simulation sim, SimNode reader, QueryCache<String, Integer> view) {
        awaitReady(sim, view);
        sim.runFor(Duration.ofSeconds(8));
        awaitReady(sim, view);
        Map<String, Integer> map = matching(reader);
        Map<String, Integer> held = view.entries();
        Map<String, String> wrong = new TreeMap<>();
        map.forEach((key, value) -> {
            if (!value.equals(held.get(key))) wrong.put(key, value + " in the map, " + held.get(key) + " in the view");
        });
        held.forEach((key, value) -> {
            if (!map.containsKey(key)) wrong.put(key, "not in the map, " + value + " in the view");
        });
        assertEquals(Map.of(), wrong);
    }

    /** Checks the order of the calls and that no value of a key comes after a later one. */
    private static final class Witness implements MapFollower<String, Integer> {
        final Map<String, Integer> latest = new HashMap<>();
        final List<String> wrong = new ArrayList<>();
        final Set<Integer> doubtful = new HashSet<>();
        int stale;
        int unreadable;
        int loaded;
        int left = -1;
        LegioException end;

        @Override
        public void onEntry(int partition, String key, Integer value) {
            Integer before = latest.put(key, value);
            if (before != null && before > value) wrong.add(key + " went back from " + before + " to " + value);
        }

        @Override
        public void onRemoved(int partition, String key) {}

        @Override
        public void onStale(int partition) {
            stale++;
            doubtful.add(partition);
        }

        @Override
        public void onLoaded(int partition, int remaining) {
            loaded++;
            left = remaining;
            doubtful.remove(partition);
        }

        @Override
        public void onUnreadable(int partition) {
            unreadable++;
        }

        @Override
        public void onEnd(LegioException cause) {
            end = cause;
        }
    }

    /** Writers on each data member, each with its own keys, until {@link #stop}. */
    private static final class Writers {
        final AtomicBoolean stopped = new AtomicBoolean();
        final AtomicInteger running = new AtomicInteger();
        final AtomicInteger written = new AtomicInteger();

        Writers(List<SimNode> nodes, long seed, int keys, int pauseMillis) {
            for (int n = 0; n < nodes.size(); n++) {
                SimNode node = nodes.get(n);
                int own = n;
                running.incrementAndGet();
                node.run("writer " + n, () -> {
                    Random random = new Random(seed * 31 + own);
                    LegioMap<String, Integer> map = node.map("m");
                    int[] last = new int[keys];
                    try {
                        while (!stopped.get()) {
                            int k = random.nextInt(keys);
                            String key = own + "-" + k;
                            last[k] += 1 + random.nextInt(2);
                            try {
                                if (random.nextInt(8) == 0) {
                                    map.remove(key);
                                } else {
                                    map.put(key, 1_000 + last[k]);
                                }
                                written.incrementAndGet();
                            } catch (LegioException refused) {
                                // a member failed: the writer goes on
                            }
                            if (random.nextInt(4) == 0) node.sleep(Duration.ofMillis(random.nextInt(pauseMillis)));
                        }
                    } finally {
                        running.decrementAndGet();
                    }
                });
            }
        }

        void stop(Simulation sim) {
            stopped.set(true);
            sim.await("the writers", () -> running.get() == 0, SOON);
        }
    }

    private static void fill(SimNode node, int entries) {
        Map<String, Integer> batch = new HashMap<>();
        for (int i = 0; i < entries; i++) batch.put("cold-" + i, i);
        node.<String, Integer>map("m").putAll(batch);
    }

    // --- the first load, and changes ------------------------------------------------------------------

    /** Messages are lost both ways, so that answers are read twice and requests made twice. */
    @Test
    void aViewOpenedDuringWritesMissesNothingAndNeverGoesBack() {
        Seeds.check(withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            fill(c.data().getFirst(), 4_000);
            Random random = new Random(sim.seed());
            sim.network().dropAnswers(bytes -> {
                short type = type(bytes);
                return (type == EVENTS_ACK || type == LOAD_ANSWER) && random.nextInt(30) == 0;
            });
            sim.network().dropRequests((from, bytes) -> type(bytes) == LOAD && random.nextInt(10) == 0);
            Writers writers = new Writers(c.data(), sim.seed(), 40, 3);
            sim.runFor(Duration.ofMillis(300));
            Witness witness = new Witness();
            c.lite().<String, Integer>map("m").follow(SOME, witness);
            QueryCache<String, Integer> remote = view(c.lite());
            QueryCache<String, Integer> local = view(c.data().get(1));
            assertThrows(IllegalStateException.class, remote::size, "a view still loading has no answer");
            awaitReady(sim, remote);
            awaitReady(sim, local);
            for (int i = 0; i < 4_000; i++) {
                Integer expected = i % 3 == 0 ? null : i;
                assertEquals(expected, remote.get("cold-" + i));
                assertEquals(expected, local.get("cold-" + i));
            }
            sim.runFor(Duration.ofSeconds(2));
            writers.stop(sim);
            assertTrue(writers.written.get() > 100, "the writers wrote " + writers.written.get());
            sim.network().dropAnswers(bytes -> false); // each loss delays the events by a call timeout
            sim.network().dropRequests((from, bytes) -> false);
            assertSame(sim, c.data().getFirst(), remote);
            assertSame(sim, c.data().getFirst(), local);
            assertEquals(List.of(), witness.wrong);
            assertEquals(0, witness.left);
            // the witness and its view got the same calls: a ready view is not reloaded for nothing
            int loaded = witness.loaded;
            sim.runFor(Duration.ofSeconds(30));
            assertEquals(loaded, witness.loaded, "loads while nothing changes");
        });
    }

    /** Each way an entry comes into the view and leaves it. */
    @Test
    void entriesEnterAndLeaveAViewWithTheirValueTheirLifetimeAndTheMap() {
        MapConfig bounded = MapConfig.builder().maxSize(271).build();
        Seeds.runOne(21, withLite(c -> c.map("bounded", bounded)), sim -> {
            Cluster c = cluster(sim);
            QueryCache<String, Integer> view = view(c.lite());
            awaitReady(sim, view);
            assertEquals(Map.of(), view.entries());
            LegioMap<String, Integer> map = c.data().get(1).map("m");
            map.put("k", 3); // outside
            map.put("a", 1);
            map.put("k", 4); // enters
            sim.await("entries", () -> view.size() == 2, SOON);
            map.put("k", 5); // stays
            sim.await("an update", () -> view.get("k") == 5, SOON);
            map.put("k", 6); // leaves
            sim.await("an exit", () -> !view.containsKey("k"), SOON);
            map.put("k", 7);
            sim.await("a return", () -> view.containsKey("k"), SOON);
            map.remove("k");
            sim.await("a removal", () -> !view.containsKey("k"), SOON);
            map.put("ttl", 1, Duration.ofSeconds(2));
            map.put("idle", 1, Duration.ZERO, Duration.ofSeconds(2));
            sim.await("two more", () -> view.size() == 3, SOON);
            sim.await("their expiry", () -> view.size() == 1, Duration.ofSeconds(20));
            for (int i = 0; i < 300; i++) map.put("n-" + i, 1);
            sim.await("many", () -> view.size() == 301, SOON);
            map.clear();
            sim.await("a cleared view", () -> view.state() == State.READY && view.size() == 0, SOON);
            map.put("k", 8);
            sim.await("a change after it", () -> view.size() == 1, SOON);

            LegioMap<String, Integer> small = c.lite().map("bounded");
            var limited = view("small", 1000, f -> small.follow(SOME, f));
            for (int i = 0; i < 1000; i++) small.set("n-" + i, 1);
            sim.runFor(Duration.ofSeconds(5));
            assertTrue(small.size() < 1000, "evictions");
            assertEquals(small.keySet(), limited.entries().keySet());
        });
    }

    @Test
    void anEntryLoadedFromTheStoreOfTheMapEntersTheView() {
        var store = new SimulatedMapStoreTest.RecordingStore<String, Integer>();
        for (int i = 0; i < 30; i++) store.put("row-" + i, i);
        MapConfig stored =
                MapConfig.builder().store(MapStoreConfig.builder(store).build()).build();
        Seeds.runOne(22, withLite(c -> c.map("m", stored)), sim -> {
            Cluster c = cluster(sim);
            QueryCache<String, Integer> view = view(c.lite());
            awaitReady(sim, view);
            assertEquals(0, view.size());
            LegioMap<String, Integer> map = c.data().getFirst().map("m");
            assertEquals(1, map.get("row-1")); // loaded by a read
            assertEquals(3, map.get("row-3")); // does not match
            assertTrue(map.setTtl("row-2", Duration.ofHours(1))); // loaded, then given a lifetime
            sim.await("loaded entries", () -> view.size() == 2, SOON);
            assertEquals(Map.of("row-1", 1, "row-2", 2), view.entries());
            assertEquals(State.READY, view.state());
            map.loadAll();
            sim.await("the whole store", () -> view.size() == 20, SOON);
            assertSame(sim, c.data().getFirst(), view);
        });
    }

    // --- failures -------------------------------------------------------------------------------------

    /** Views opened at random moments while members crash, leave and join. */
    @Test
    void viewsConvergeAfterCrashesDeparturesAndMigrations() {
        AtomicInteger stale = new AtomicInteger();
        Seeds.check(Simulation.Builder::mapsOnly, sim -> {
            Random random = new Random(sim.seed());
            List<SimNode> live = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start(), sim.start()));
            sim.awaitMembers(4, live.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, live.getFirst(), Redundancy.SAFE);
            fill(live.getFirst(), 1_000);
            SimNode reader = live.getFirst();
            Writers writers = new Writers(List.of(reader), sim.seed(), 100, 10);
            Witness witness = new Witness();
            reader.<String, Integer>map("m").follow(SOME, witness);
            List<QueryCache<String, Integer>> views = new ArrayList<>();
            for (int round = 0; round < 4; round++) {
                sim.runFor(Duration.ofMillis(random.nextInt(1_500)));
                views.add(view(reader));
                sim.runFor(Duration.ofMillis(random.nextInt(40))); // often in the middle of its load
                SimNode other = live.get(1 + random.nextInt(live.size() - 1));
                switch (random.nextInt(3)) {
                    case 0 -> {
                        other.crash();
                        live.remove(other);
                        live.add(sim.start());
                    }
                    case 1 -> {
                        other.shutdown();
                        live.remove(other);
                        live.add(sim.start());
                    }
                    default -> live.add(sim.start());
                }
                sim.awaitMembers(live.size(), live.toArray(SimNode[]::new));
                if (random.nextBoolean()) SimulatedClusterTest.awaitRedundancy(sim, reader, Redundancy.SAFE);
            }
            writers.stop(sim);
            for (var view : views) assertSame(sim, reader, view);
            stale.addAndGet(witness.stale);
        });
        assertTrue(stale.get() > 0, "a new primary puts its partitions in doubt");
    }

    /** Both sides of a cut write; the view of each side follows the map through the merge. */
    @Test
    void viewsConvergeAfterASplitAndItsMerge() {
        Seeds.check(Simulation.Builder::mapsOnly, sim -> {
            List<SimNode> n = List.of(sim.start(), sim.start(), sim.start(), sim.start(), sim.start());
            sim.awaitMembers(5, n.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, n.getFirst(), Redundancy.SAFE);
            fill(n.getFirst(), 500);
            QueryCache<String, Integer> large = view(n.get(0));
            QueryCache<String, Integer> small = view(n.get(4));
            Witness witness = new Witness();
            n.get(4).<String, Integer>map("m").follow(SOME, witness);
            awaitReady(sim, large);
            awaitReady(sim, small);
            Writers writers = new Writers(List.of(n.get(0), n.get(4)), sim.seed(), 100, 20);
            sim.partition(n.subList(0, 3), n.subList(3, 5));
            sim.awaitMembers(3, n.get(0), n.get(1), n.get(2));
            sim.awaitMembers(2, n.get(3), n.get(4));
            n.get(4).<String, Integer>map("m").put("small side", 1);
            sim.await("the view of the small side", () -> small.containsKey("small side"), SOON);
            sim.heal();
            sim.awaitMembers(5, n.toArray(SimNode[]::new));
            sim.runFor(Duration.ofSeconds(new Random(sim.seed()).nextInt(5)));
            writers.stop(sim);
            SimulatedClusterTest.awaitRedundancy(sim, n.getFirst(), Redundancy.SAFE);
            assertSame(sim, n.get(1), large);
            assertSame(sim, n.get(1), small);
        });
    }

    /** The members give up on the subscriber and forget it, with entries still to send. */
    @Test
    void aSubscriberThatStopsForAWhileLoadsAgain() {
        Seeds.check(withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            fill(c.data().getFirst(), 6_000);
            boolean writes = sim.seed() % 2 == 0;
            QueryCache<String, Integer> view = view(c.lite());
            sim.runFor(Duration.ofMillis(new Random(sim.seed()).nextInt(25)));
            c.lite().pause();
            sim.awaitMembers(3, c.data().toArray(SimNode[]::new));
            if (writes) c.data().getFirst().<String, Integer>map("m").put("meanwhile", 1);
            c.lite().resume();
            sim.awaitMembers(4, c.data().get(0), c.data().get(1), c.data().get(2), c.lite());
            assertSame(sim, c.data().getFirst(), view);
            assertEquals(writes ? 4_001 : 4_000, view.size());
        });
    }

    /** A map that must not be read is not read from a view either. */
    @Test
    void aViewIsStaleForAsLongAsItsMapHasNoReadQuorum() {
        MapConfig protectedReads = MapConfig.builder()
                .minClusterSize(3)
                .quorumOn(QuorumOn.READS_AND_WRITES)
                .build();
        Seeds.check(b -> b.mapsOnly().nodes(c -> c.map("m", protectedReads)), sim -> {
            List<SimNode> n = List.of(sim.start(), sim.start(), sim.start(), sim.start(), sim.start());
            sim.awaitMembers(5, n.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, n.getFirst(), Redundancy.SAFE);
            fill(n.getFirst(), 300);
            QueryCache<String, Integer> large = view(n.get(0));
            QueryCache<String, Integer> small = view(n.get(4));
            Witness witness = new Witness();
            n.get(4).<String, Integer>map("m").follow(SOME, witness);
            awaitReady(sim, large);
            awaitReady(sim, small);
            sim.await("a loaded follower", () -> witness.left == 0, SOON);
            sim.partition(n.subList(0, 3), n.subList(3, 5));
            sim.awaitMembers(2, n.get(3), n.get(4));
            sim.await("a stale view", () -> small.state() == State.STALE, Duration.ofSeconds(5));
            int known = small.size();
            assertTrue(known > 0, "the last known entries");
            sim.runFor(Duration.ofSeconds(2));
            assertEquals(271, witness.doubtful.size(), "also the partitions whose primary is still there");
            sim.awaitMembers(3, n.get(0), n.get(1), n.get(2));
            awaitReady(sim, large);
            n.get(1).<String, Integer>map("m").put("large side", 1);
            sim.await("the change", () -> large.containsKey("large side"), SOON);
            for (int i = 0; i < 20; i++) {
                sim.runFor(Duration.ofSeconds(1));
                assertEquals(State.STALE, small.state());
            }
            assertEquals(known, small.size(), "the last known entries");
            sim.heal();
            sim.awaitMembers(5, n.toArray(SimNode[]::new));
            assertSame(sim, n.get(1), small);
        });
    }

    /** No data member is left: nothing says that the entries changed, nor that they did not. */
    @Test
    void aViewIsStaleWhenNoMemberHoldsTheMap() {
        Seeds.runOne(23, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            fill(c.data().getFirst(), 30);
            QueryCache<String, Integer> view = view(c.lite());
            awaitReady(sim, view);
            c.data().forEach(SimNode::crash);
            sim.await("a stale view", () -> view.state() == State.STALE, SOON);
            assertEquals(20, view.size());
            SimNode anew = sim.start();
            sim.awaitMembers(2, anew, c.lite());
            assertSame(sim, anew, view);
            assertEquals(0, view.size());
        });
    }

    /** The follower stops reading: the members drop what they cannot keep, and say so. */
    @Test
    void aFollowerTooSlowIsToldItIsStaleThenCatchesUp() {
        Seeds.runOne(24, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> followed = c.lite().map("m");
            AtomicBoolean stuck = new AtomicBoolean();
            Witness witness = new Witness();
            var view = view("slow", 100_000, f -> followed.follow(SOME, slowed(c.lite(), stuck, witness, f)));
            awaitReady(sim, view);
            assertEquals(0, witness.stale);
            stuck.set(true);
            LegioMap<String, Integer> map = c.data().getFirst().map("m");
            Map<String, Integer> batch = new HashMap<>();
            for (int round = 0; round < 24; round++) {
                for (int i = 0; i < 2_000; i++) batch.put("k-" + i, 3 * round + 1 + i % 2);
                map.putAll(batch);
            }
            for (int i = 0; i < 500; i++) map.remove("k-" + i);
            stuck.set(false);
            sim.await("a stale view", () -> witness.stale > 0, SOON);
            assertSame(sim, c.data().getFirst(), view);
            assertEquals(1_500, view.size());
            assertEquals(List.of(), witness.wrong);
        });
    }

    /** Waits before each call while {@code stuck}, then calls both. */
    private static MapFollower<String, Integer> slowed(
            SimNode node, AtomicBoolean stuck, Witness witness, MapFollower<String, Integer> next) {
        return new MapFollower<>() {
            private void pause() {
                while (stuck.get()) node.sleep(Duration.ofMillis(50));
            }

            @Override
            public void onEntry(int partition, String key, Integer value) {
                pause();
                witness.onEntry(partition, key, value);
                next.onEntry(partition, key, value);
            }

            @Override
            public void onRemoved(int partition, String key) {
                pause();
                next.onRemoved(partition, key);
            }

            @Override
            public void onStale(int partition) {
                witness.onStale(partition);
                next.onStale(partition);
            }

            @Override
            public void onLoaded(int partition, int remaining) {
                next.onLoaded(partition, remaining);
            }
        };
    }

    /** The queue of the primary fills up with the entries of a load themselves. */
    @Test
    void aLoadCaughtInAFloodOfChangesStartsAgain() {
        Seeds.check(withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            fill(c.data().getFirst(), 3_000);
            LegioMap<String, Integer> followed = c.lite().map("m");
            AtomicBoolean stuck = new AtomicBoolean(true);
            Witness witness = new Witness();
            var view = view("flooded", 100_000, f -> followed.follow(SOME, slowed(c.lite(), stuck, witness, f)));
            sim.runFor(Duration.ofMillis(20));
            LegioMap<String, Integer> map = c.data().getFirst().map("m");
            Map<String, Integer> batch = new HashMap<>();
            for (int round = 0; round < 20; round++) {
                for (int i = 0; i < 2_000; i++) batch.put("k-" + i, 3 * round + 1);
                map.putAll(batch);
            }
            stuck.set(false);
            assertSame(sim, c.data().getFirst(), view);
            assertEquals(4_000, view.size());
        });
    }

    /** The primary states its entries, then has to drop some of them while the subscriber cannot be reached. */
    @Test
    void aLoadPartlyDroppedStartsAgain() {
        Seeds.check(withLite(c -> c), sim -> {
            SimNode primary = sim.start();
            sim.runFor(Duration.ofSeconds(5));
            SimNode lite = sim.start("node-4");
            sim.awaitMembers(2, primary, lite);
            fill(primary, 1_200);
            AtomicBoolean loading = new AtomicBoolean();
            sim.network().dropRequests((from, bytes) -> {
                if (type(bytes) == LOAD && bytes.length > 1_000) loading.set(true); // most partitions at once
                return type(bytes) == EVENTS && loading.get();
            });
            QueryCache<String, Integer> view = view(lite);
            sim.await("a load", loading::get, SOON);
            sim.runFor(Duration.ofMillis(200));
            // about half of what was stated is pushed out of the full queue
            flood(primary, 92 + new Random(sim.seed()).nextInt(6));
            assertEquals(State.LOADING, view.state());
            sim.network().dropRequests((from, bytes) -> false);
            assertSame(sim, primary, view);
            assertEquals(900, view.size());
        });
    }

    /** Makes 100 changes a round, all in one partition: the others have nothing new to say. */
    private static void flood(SimNode node, int rounds) {
        LegioMap<String, Integer> map = node.map("m");
        int hot = map.partitionOf("hot");
        List<String> keys = IntStream.range(0, 100_000)
                .mapToObj(i -> "hot-" + i)
                .filter(key -> map.partitionOf(key) == hot)
                .limit(100)
                .toList();
        Map<String, Integer> batch = new HashMap<>();
        for (int round = 0; round < rounds; round++) {
            for (String key : keys) batch.put(key, 3 * round + 1);
            map.putAll(batch);
        }
    }

    /** A partition larger than the queue of the primary comes in several answers. */
    @Test
    void aPartitionLargerThanTheQueueIsLoadedInFull() {
        Seeds.runOne(26, withLite(c -> c.partitionCount(3)), sim -> {
            SimNode primary = sim.start();
            SimNode lite = sim.start("node-4");
            sim.awaitMembers(2, primary, lite);
            fill(primary, 45_000);
            QueryCache<String, Integer> view = view(lite);
            assertSame(sim, primary, view);
            assertEquals(30_000, view.size());
        });
    }

    /** The primary has little room left for the subscriber: a load must not push changes out. */
    @Test
    void aLoadWaitsForTheQueueToDrain() {
        Seeds.check(withLite(c -> c), sim -> {
            SimNode primary = sim.start();
            SimNode lite = sim.start("node-4");
            sim.awaitMembers(2, primary, lite);
            fill(primary, 1_200);
            AtomicBoolean loading = new AtomicBoolean();
            AtomicBoolean loads = new AtomicBoolean();
            AtomicBoolean events = new AtomicBoolean(true);
            sim.network().dropRequests((from, bytes) -> {
                if (type(bytes) == LOAD && bytes.length > 1_000) loading.set(true); // most partitions at once
                return type(bytes) == EVENTS && !events.get() || type(bytes) == LOAD && loading.get() && !loads.get();
            });
            Witness witness = new Witness();
            LegioMap<String, Integer> followed = lite.map("m");
            var view = view("full", 100_000, f -> followed.follow(SOME, slowed(lite, new AtomicBoolean(), witness, f)));
            sim.await("a load", loading::get, SOON);
            flood(primary, 1);
            sim.await(
                    "a first change", () -> witness.latest.keySet().stream().anyMatch(k -> k.startsWith("hot-")), SOON);
            events.set(false);
            flood(primary, 95);
            loads.set(true);
            sim.runFor(Duration.ofSeconds(12));
            sim.network().dropRequests((from, bytes) -> false);
            assertSame(sim, primary, view);
            assertEquals(0, witness.stale, "changes were lost");
        });
    }

    /** Each clear puts the whole view in doubt, but does not have it loaded again at once. */
    @Test
    void aMapClearedAgainAndAgainIsNotLoadedEachTime() {
        Seeds.check(withLite(c -> c), sim -> {
            SimNode primary = sim.start();
            SimNode lite = sim.start("node-4");
            sim.awaitMembers(2, primary, lite);
            QueryCache<String, Integer> view = view(lite);
            awaitReady(sim, view);
            AtomicInteger loads = new AtomicInteger();
            sim.network().dropRequests((from, bytes) -> {
                if (type(bytes) == LOAD) loads.incrementAndGet();
                return false;
            });
            LegioMap<String, Integer> map = primary.map("m");
            for (int i = 0; i < 100; i++) {
                map.put("k", 1);
                map.clear();
                sim.runFor(Duration.ofMillis(10));
            }
            map.put("last", 1);
            assertSame(sim, primary, view);
            assertTrue(loads.get() > 0 && loads.get() < 30, loads.get() + " loads for 100 clears");
        });
    }

    /** The end of a load is read twice, with changes behind it, while the follower has not heard of it yet. */
    @Test
    void theEndOfALoadReadTwiceDoesNotBringOldValuesBack() {
        Seeds.check(withLite(c -> c), sim -> {
            SimNode primary = sim.start();
            SimNode lite = sim.start("node-4");
            sim.awaitMembers(2, primary, lite);
            fill(primary, 300);
            AtomicBoolean loading = new AtomicBoolean();
            sim.network().dropRequests((from, bytes) -> {
                if (type(bytes) == LOAD && bytes.length > 1_000) loading.set(true); // most partitions at once
                return type(bytes) == EVENTS && loading.get();
            });
            AtomicBoolean stuck = new AtomicBoolean();
            Witness witness = new Witness();
            LegioMap<String, Integer> followed = lite.map("m");
            var view = view("twice", 100_000, f -> followed.follow(SOME, slowed(lite, stuck, witness, f)));
            sim.await("a load", loading::get, SOON);
            sim.runFor(Duration.ofMillis(200));
            LegioMap<String, Integer> map = primary.map("m");
            for (int value = 1; value < 60; value++) {
                for (int i = 0; i < 5; i++) map.put("hot-" + i, 1_000 + value);
            }
            stuck.set(true);
            Random random = new Random(sim.seed());
            sim.network().dropAnswers(bytes -> type(bytes) == EVENTS_ACK && random.nextBoolean());
            sim.network().dropRequests((from, bytes) -> false);
            sim.runFor(Duration.ofSeconds(40));
            sim.network().dropAnswers(bytes -> false);
            stuck.set(false);
            assertSame(sim, primary, view);
            assertEquals(List.of(), witness.wrong);
        });
    }

    // --- refusals, bounds and the end -----------------------------------------------------------------

    private static final EntryPredicate<String, Integer> FAILS_ON_13 = (key, value) -> {
        if (value == 13) throw new IllegalStateException("13");
        return true;
    };

    @Test
    void anEntryThePredicateFailsOnIsLeftOutWithoutALoop() {
        Seeds.runOne(25, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> map = c.data().getFirst().map("m");
            map.put("before", 13);
            map.put("fine", 1);
            LegioMap<String, Integer> followed = c.lite().map("m");
            Witness witness = new Witness();
            followed.follow(FAILS_ON_13, witness);
            var view = view("13", 100, f -> followed.follow(FAILS_ON_13, f));
            awaitReady(sim, view);
            assertEquals(Map.of("fine", 1), view.entries());
            assertEquals(1, view.status().unreadable());
            int loaded = witness.loaded;
            map.put("fine", 13);
            sim.await("the entry left out", () -> view.size() == 0, SOON);
            map.put("fine", 2);
            map.put("before", 3);
            sim.await("both entries", () -> view.size() == 2, SOON);
            assertEquals(2, view.status().unreadable());
            assertEquals(2, witness.unreadable);
            assertEquals(loaded, witness.loaded, "no load for a failure");
            assertEquals(State.READY, view.state());
        });
    }

    @Test
    void anEncryptedMapIsRefused() {
        KeyProvider keys = KeyProvider.builder()
                .key("k1", new byte[KeyProvider.KEY_BYTES])
                .current("k1")
                .hmacKey(new byte[KeyProvider.KEY_BYTES])
                .build();
        MapConfig encrypted = MapConfig.builder().encrypted(true).build();
        Seeds.runOne(26, withLite(c -> c.keyProvider(keys).map("secret", encrypted)), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> map = c.lite().map("secret");
            var refused = assertThrows(LegioException.class, () -> map.follow(SOME, new Witness()));
            assertTrue(refused.getMessage().contains("encrypted"), refused.getMessage());
        });
    }

    @Test
    void theConditionsOfQueriesSelectTheEntriesOfAView() {
        Seeds.runOne(27, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            fill(c.data().getFirst(), 30);
            LegioMap<String, Integer> map = c.lite().map("m");
            var view = view("q", 100, f -> map.follow(Predicates.where("this >= 20"), f));
            awaitReady(sim, view);
            assertEquals(10, view.size());
        });
    }

    /** The members forget a closed view: a change costs nothing more, even after the subscriptions are renewed. */
    @Test
    void aClosedViewCostsTheMembersNothing() {
        Seeds.runOne(28, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            fill(c.data().getFirst(), 30);
            QueryCache<String, Integer> view = view(c.lite());
            awaitReady(sim, view);
            var tooSmall =
                    view("small", 10, f -> c.lite().<String, Integer>map("m").follow(SOME, f));
            sim.await("a view too small", () -> tooSmall.state() == State.CLOSED, SOON);
            assertNotNull(tooSmall.status().cause());
            assertEquals(0, tooSmall.status().entries());
            assertThrows(IllegalStateException.class, () -> tooSmall.get("cold-1"));
            view.close();
            view.close();
            assertThrows(IllegalStateException.class, view::entries);
            assertNull(view.status().cause());
            sim.runFor(Duration.ofSeconds(3));
            AtomicInteger sent = new AtomicInteger();
            sim.network().observeRequests(bytes -> {
                short type = type(bytes);
                if (type == EVENTS || type == LOAD || type == SUBSCRIBE || type == RENEW) sent.incrementAndGet();
            });
            for (int i = 0; i < 30; i++)
                c.data().getFirst().<String, Integer>map("m").put("k-" + i, 1);
            sim.runFor(Duration.ofSeconds(5));
            assertEquals(0, sent.get());
            sim.network().observeRequests(bytes -> {});
        });
    }

    @Test
    void theStopOfItsMemberEndsAView() {
        Seeds.runOne(29, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            QueryCache<String, Integer> view = view(c.lite());
            Witness witness = new Witness();
            Registration closed = c.lite().<String, Integer>map("m").follow(SOME, witness);
            closed.close();
            awaitReady(sim, view);
            c.lite().shutdown();
            sim.await("the end of the view", () -> view.state() == State.CLOSED, SOON);
            assertTrue(view.status().cause().getMessage().contains("stopped"));
            assertNull(witness.end, "a registration closed before gets no call");
            assertFalse(witness.left == 0 && witness.loaded == 0);
        });
    }
}
