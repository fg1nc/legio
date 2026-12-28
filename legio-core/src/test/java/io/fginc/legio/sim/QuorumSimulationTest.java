package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryProcessor;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapConfig.QuorumOn;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.QuorumException;
import io.fginc.legio.QuorumInfo;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.query.Predicates;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.ThrowingSupplier;

/**
 * Split-brain protection over many seeds: after a 2|3 cut, the three-node side keeps serving the
 * protected maps and the two-node side refuses them; after the heal, every node reads exactly what
 * the larger side wrote, and nothing the smaller side was asked to write.
 */
class QuorumSimulationTest {

    /** Protected writes: three of five data members. */
    static final String ORDERS = "orders";

    /** Protected reads and writes. */
    static final String ACCOUNTS = "accounts";

    /** Not protected: both sides write, the later write wins at the heal. */
    static final String CACHE = "cache";

    static Simulation.Builder protectedMaps(Simulation.Builder sim) {
        return sim.nodes(
                c -> c.map(ORDERS, MapConfig.builder().minClusterSize(3).build())
                        .map(
                                ACCOUNTS,
                                MapConfig.builder()
                                        .minClusterSize(3)
                                        .quorumOn(QuorumOn.READS_AND_WRITES)
                                        .build()));
    }

    @Test
    void onlyTheLargerSideServesProtectedMapsAndTheHealKeepsItsWrites() {
        Seeds.check(QuorumSimulationTest::protectedMaps, QuorumSimulationTest::splitTwoThree);
    }

    @Test
    void aPrimaryWithoutQuorumRefusesWhatItsCallerWouldAccept() {
        Seeds.check(QuorumSimulationTest::protectedOnTheOwnerSide, QuorumSimulationTest::ownerSideRefusal);
    }

    /**
     * The primary refuses at once on every partition it serves, including one still syncing with
     * the member just cut away: the refusal depends on its view only, not on its copy.
     */
    @Test
    void aPrimaryWithoutQuorumRefusesAtOnceOnEveryPartition() {
        Seeds.check(QuorumSimulationTest::protectedOnTheOwnerSide, QuorumSimulationTest::refusalOnEveryPartition);
    }

    /** {@link #ORDERS} protected on node-2 and node-3 only: node-1, the caller, checks nothing itself. */
    static Simulation.Builder protectedOnTheOwnerSide(Simulation.Builder sim) {
        return protectOwners(sim, 3);
    }

    private static Simulation.Builder protectOwners(Simulation.Builder sim, int minimum) {
        var config = MapConfig.builder().minClusterSize(minimum).build();
        return sim.node("node-2", c -> c.map(ORDERS, config)).node("node-3", c -> c.map(ORDERS, config));
    }

    @Test
    void aPrimaryWithQuorumDoesNotWaitForACopyFromADeadMember() {
        // Seed 10 cuts node-3 off during a partition transfer. The two survivors have quorum
        // as soon as they agree on the new view, even if an old chunk is still in flight.
        Seeds.runOne(10L, builder -> protectOwners(builder, 2), sim -> {
            SimNode caller = sim.start();
            SimNode owner = sim.start();
            SimNode away = sim.start();
            sim.awaitMembers(3, caller, owner, away);
            sim.partition(List.of(caller, owner), List.of(away));
            sim.awaitMembers(2, caller, owner);
            LegioMap<String, String> orders = caller.map(ORDERS);
            assertTrue(owner.map(ORDERS).hasQuorum());
            String key = IntStream.range(0, 10_000)
                    .mapToObj(i -> "k" + i)
                    .filter(k -> orders.ownerOf(k).orElseThrow().equals(owner.member()))
                    .findFirst()
                    .orElseThrow();
            Duration sent = sim.scheduler().elapsed();
            orders.put(key, "v");
            Duration took = sim.scheduler().elapsed().minus(sent);
            assertTrue(took.compareTo(AT_ONCE) < 0, "put waited " + took);
            assertEquals("v", owner.<String, String>map(ORDERS).get(key));
        });
    }

    /** The external store of the current seed's {@link #writeBehindWaitsForTheQuorum} run. */
    private static final AtomicReference<SimulatedMapStoreTest.RecordingStore<String, Integer>> LEDGER_STORE =
            new AtomicReference<>();

    /**
     * Write-behind on a protected map: the member cut away keeps its queued writes instead of
     * storing them, while the larger side overwrites the same keys and stores the new values; the
     * store never sees the cut-away member's older values, before or after the heal.
     */
    @Test
    void writeBehindWaitsForTheQuorum() {
        Seeds.check(
                sim -> {
                    var store = new SimulatedMapStoreTest.RecordingStore<String, Integer>();
                    LEDGER_STORE.set(store);
                    return sim.nodes(c -> c.map(
                            "ledger",
                            MapConfig.builder()
                                    .minClusterSize(2)
                                    .store(MapStoreConfig.builder(store)
                                            .writeDelay(Duration.ofSeconds(30))
                                            .build())
                                    .build()));
                },
                sim -> {
                    var store = LEDGER_STORE.get();
                    SimNode alone = sim.start();
                    SimNode b = sim.start();
                    SimNode c = sim.start();
                    sim.awaitMembers(3, alone, b, c);
                    LegioMap<String, Integer> ledger = alone.map("ledger");
                    for (int i = 0; i < 30; i++) {
                        ledger.put("k" + i, 1);
                    }
                    sim.partition(List.of(alone), List.of(b, c));
                    sim.awaitMembers(1, alone);
                    sim.awaitMembers(2, b, c);
                    assertFalse(ledger.hasQuorum());
                    LegioMap<String, Integer> onLarge = b.map("ledger");
                    for (int i = 0; i < 30; i++) {
                        onLarge.put("k" + i, 2);
                    }
                    sim.await(
                            "the larger side stores its values",
                            () -> IntStream.range(0, 30)
                                    .allMatch(i -> Integer.valueOf(2).equals(store.row("k" + i))),
                            Duration.ofSeconds(60));
                    sim.runFor(Duration.ofSeconds(40));
                    sim.heal();
                    sim.awaitMembers(3, alone, b, c);
                    sim.runFor(Duration.ofSeconds(40));
                    for (int i = 0; i < 30; i++) {
                        assertEquals(List.of(2), store.history("k" + i), "k" + i + " stored once, by the larger side");
                    }
                });
    }

    @Test
    void aProtectedMapWaitsForItsMembersAtStartup() {
        Seeds.check(
                sim -> sim.nodes(c ->
                        c.map("orders-*", MapConfig.builder().minClusterSize(2).build())),
                sim -> {
                    SimNode first = sim.start();
                    LegioMap<String, String> orders = first.map("orders-eu");
                    assertFalse(orders.hasQuorum());
                    QuorumException refused = assertThrows(QuorumException.class, () -> orders.put("k", "v"));
                    assertEquals(2, refused.required());
                    assertEquals(1, refused.seen());
                    assertEquals("orders-eu", refused.map());
                    assertNull(orders.get("k"), "reads are not protected by default");
                    assertEquals(
                            List.of(new QuorumInfo("orders-*", 2, QuorumOn.WRITES, 1)),
                            first.info().quorums());
                    assertTrue(first.map("other").hasQuorum());
                    first.map("other").put("k", "v");

                    SimNode second = sim.start();
                    sim.awaitMembers(2, first, second);
                    assertTrue(orders.hasQuorum());
                    orders.put("k", "v");
                    assertEquals("v", second.<String, String>map("orders-eu").get("k"));
                    assertTrue(first.info().quorums().getFirst().present());
                    assertTrue(
                            first.info().toString().contains("orders-*"),
                            first.info().toString());
                });
    }

    /**
     * Five nodes cut 2|3. The smaller side refuses every write to {@link #ORDERS} and every
     * operation on {@link #ACCOUNTS}, still reads {@link #ORDERS} and writes {@link #CACHE}; the
     * larger side serves everything. After the heal the protected maps hold the larger side's
     * writes on every node, and {@link #CACHE} the later write of each key.
     */
    static void splitTwoThree(Simulation sim) {
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            nodes.add(sim.start());
        }
        sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
        Map<String, String> orders = new HashMap<>();
        Map<String, String> accounts = new HashMap<>();
        Map<String, String> cache = new HashMap<>();
        LegioMap<String, String> first = nodes.getFirst().map(ORDERS);
        for (int i = 0; i < 50; i++) {
            first.put("o" + i, "before");
            orders.put("o" + i, "before");
            nodes.getFirst().map(ACCOUNTS).put("a" + i, "before");
            accounts.put("a" + i, "before");
        }

        List<SimNode> small = nodes.subList(0, 2);
        List<SimNode> large = nodes.subList(2, 5);
        sim.partition(small, large);
        sim.awaitMembers(2, small.toArray(SimNode[]::new));
        sim.awaitMembers(3, large.toArray(SimNode[]::new));

        int acknowledgedOnSmall = 0;
        for (SimNode n : small) {
            LegioMap<String, String> o = n.map(ORDERS);
            LegioMap<String, String> a = n.map(ACCOUNTS);
            assertFalse(o.hasQuorum());
            assertFalse(a.hasQuorum());
            assertTrue(n.<String, String>map(CACHE).hasQuorum());
            assertFalse(n.info().quorums().getFirst().present());
            EntryProcessor<String, String, String> touch = entry -> {
                entry.setValue("processed");
                return "done";
            };
            for (int i = 0; i < 20; i++) {
                String key = "o" + i;
                String account = "a" + i;
                acknowledgedOnSmall += refused(() -> o.put(key, "small"));
                acknowledgedOnSmall += refused(() -> o.remove(key));
                acknowledgedOnSmall += refused(() -> o.putIfAbsent("small-" + key, "small"));
                acknowledgedOnSmall += refused(() -> o.replace(key, "before", "small"));
                acknowledgedOnSmall += refused(() -> o.executeOnKey(key, touch));
                acknowledgedOnSmall += refused(() -> a.put(account, "small"));
                o.get(key); // reads still answer, from this side's copies
                refused(() -> a.get(account));
            }
            acknowledgedOnSmall += refused(() -> o.executeOnKeys(Set.of("o1", "o2"), touch));
            acknowledgedOnSmall += refused(() -> o.executeOnEntries(touch));
            acknowledgedOnSmall += refused(() -> {
                o.clear();
                return null;
            });
            refused(() -> a.size());
            refused(() -> a.values(Predicates.all()));
            refused(() -> new ArrayList<>(a.entrySet()));
            o.size();
            o.values(Predicates.all());
            n.map(CACHE).put("shared", "from-small " + n.host());
        }
        assertEquals(0, acknowledgedOnSmall);

        LegioMap<String, String> onLarge = large.getFirst().map(ORDERS);
        for (int i = 0; i < 20; i++) {
            onLarge.put("o" + i, "large");
            orders.put("o" + i, "large");
            onLarge.put("large-" + i, "l" + i);
            orders.put("large-" + i, "l" + i);
            large.getLast().map(ACCOUNTS).put("a" + i, "large");
            accounts.put("a" + i, "large");
        }
        assertEquals(orders.get("o3"), large.getLast().map(ORDERS).get("o3"));
        sim.runFor(Duration.ofMillis(50));
        large.getFirst().map(CACHE).put("shared", "from-large");
        cache.put("shared", "from-large");

        sim.heal();
        sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
        Set<String> orderKeys = new TreeSet<>(orders.keySet());
        for (int i = 0; i < 20; i++) {
            orderKeys.add("small-o" + i); // the refused putIfAbsent never wrote them
        }
        PartitionEpochSimulationTest.awaitContent(sim, nodes, ORDERS, orders, orderKeys);
        PartitionEpochSimulationTest.awaitContent(sim, nodes, ACCOUNTS, accounts, accounts.keySet());
        PartitionEpochSimulationTest.awaitContent(sim, nodes, CACHE, cache, cache.keySet());
        for (SimNode n : small) {
            assertTrue(n.map(ORDERS).hasQuorum());
            n.map(ORDERS).put("after-" + n.host(), "ok");
        }
    }

    /**
     * Three nodes; {@code node-1} has no protection, the others protect {@link #ORDERS} with three
     * members. Cut away {@code node-3}: {@code node-1} accepts the write and routes it, the
     * primary {@code node-2} refuses it, and nothing is stored.
     */
    static void ownerSideRefusal(Simulation sim) {
        SimNode caller = sim.start();
        SimNode owner = sim.start();
        SimNode away = sim.start();
        sim.awaitMembers(3, caller, owner, away);
        sim.partition(List.of(caller, owner), List.of(away));
        sim.awaitMembers(2, caller, owner);
        LegioMap<String, String> orders = caller.map(ORDERS);
        assertTrue(orders.hasQuorum(), "node-1 has no protection");
        assertFalse(owner.map(ORDERS).hasQuorum());

        String key = null;
        for (int i = 0; key == null; i++) {
            if (orders.ownerOf("k" + i).orElseThrow().equals(owner.member())) {
                key = "k" + i;
            }
        }
        String ownedByTheOwner = key;
        LegioException refused = assertThrows(LegioException.class, () -> orders.put(ownedByTheOwner, "v"));
        assertFalse(refused instanceof QuorumException, "the caller has no protection of its own");
        assertTrue(refused.getMessage().contains("sees 2 data members, the map needs 3"), refused.getMessage());
        assertNull(owner.<String, String>map(ORDERS).get(ownedByTheOwner));

        sim.heal();
        sim.awaitMembers(3, caller, owner, away);
        orders.put(ownedByTheOwner, "v");
        assertEquals("v", owner.<String, String>map(ORDERS).get(ownedByTheOwner));
    }

    /**
     * A refusal takes one round trip from the caller to the primary; one that takes this long means
     * the primary waited for something its answer does not depend on (a partition sync waits up to
     * {@code callTimeout}, 5 s, as long as the caller itself).
     */
    static final Duration AT_ONCE = Duration.ofSeconds(1);

    /**
     * Same cut as {@link #ownerSideRefusal}; then a put on one key of each partition the owner
     * serves is refused, with the owner's reason, within {@link #AT_ONCE}, and nothing is written.
     */
    static void refusalOnEveryPartition(Simulation sim) {
        SimNode caller = sim.start();
        SimNode owner = sim.start();
        SimNode away = sim.start();
        sim.awaitMembers(3, caller, owner, away);
        sim.partition(List.of(caller, owner), List.of(away));
        sim.awaitMembers(2, caller, owner);
        LegioMap<String, String> orders = caller.map(ORDERS);
        assertTrue(orders.hasQuorum(), "node-1 has no protection");
        assertFalse(owner.map(ORDERS).hasQuorum());

        Map<Integer, String> keyOfPartition = new TreeMap<>();
        for (int i = 0; i < 10_000; i++) {
            String key = "k" + i;
            if (orders.ownerOf(key).orElseThrow().equals(owner.member())) {
                keyOfPartition.putIfAbsent(orders.partitionOf(key), key);
            }
        }
        assertFalse(keyOfPartition.isEmpty());
        keyOfPartition.forEach((partition, key) -> {
            Duration sent = sim.scheduler().elapsed();
            LegioException refused = assertThrows(LegioException.class, () -> orders.put(key, "v"));
            Duration took = sim.scheduler().elapsed().minus(sent);
            assertTrue(
                    refused.getMessage().contains("sees 2 data members, the map needs 3"),
                    "partition " + partition + ": " + refused.getMessage());
            assertTrue(took.compareTo(AT_ONCE) < 0, "partition " + partition + " refused after " + took);
        });
        LegioMap<String, String> onOwner = owner.map(ORDERS);
        keyOfPartition.values().forEach(key -> assertNull(onOwner.get(key), key));
    }

    /** Asserts that {@code operation} throws {@link QuorumException}; returns 1 if it was acknowledged instead. */
    private static int refused(ThrowingSupplier<?> operation) {
        try {
            operation.get();
            return 1;
        } catch (Throwable e) {
            assertInstanceOf(QuorumException.class, e);
            return 0;
        }
    }
}
