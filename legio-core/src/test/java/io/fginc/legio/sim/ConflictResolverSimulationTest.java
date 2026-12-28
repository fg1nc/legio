package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.ConflictResolver;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.Versioned;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BinaryOperator;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * Maps with a {@link ConflictResolver}, written on the three sides of a split without protection:
 * after the heal, every copy of every key, on every member, holds the resolver's result over what
 * the sides wrote, whatever the order the copies met in.
 */
class ConflictResolverSimulationTest {

    /** Shopping carts: the union of the items, removals merged as empty carts. */
    static final String CARTS = "carts";

    /** Bids: the highest wins, whatever its date. */
    static final String BIDS = "bids";

    static final int NODES = 6;
    static final int KEYS = 6;
    static final int SEEDS = 200;

    /** Each host's partition store, to read every copy. */
    private static final AtomicReference<Map<String, PartitionStore>> STORES = new AtomicReference<>();

    static ConflictResolver<String, Set<String>> union() {
        return ConflictResolver.merging((a, b) -> {
            TreeSet<String> all = new TreeSet<>(a);
            all.addAll(b);
            return all;
        });
    }

    /** Every node: the maps, a small partition table, a frequent comparison of copies, a store per host. */
    static UnaryOperator<Simulation.Builder> setup(Map<String, ConflictResolver<?, ?>> resolvers) {
        return sim -> {
            Map<String, PartitionStore> stores = new ConcurrentHashMap<>();
            STORES.set(stores);
            sim.clockSkew(Duration.ofMillis(300)).nodes(c -> {
                c.partitionCount(16).antiEntropyInterval(Duration.ofSeconds(2));
                resolvers.forEach((map, resolver) -> c.map(
                        map, MapConfig.builder().conflictResolver(resolver).build()));
                return c;
            });
            for (int i = 1; i <= NODES; i++) {
                String host = "node-" + i;
                sim.node(
                        host,
                        c -> c.partitionStore(n -> {
                            var store = new InMemoryPartitionStore(n);
                            stores.put(host, store);
                            return store;
                        }));
            }
            return sim;
        };
    }

    /** What the scenario wrote, and what every copy must end with. */
    record Written(Map<String, Object> expected, List<SimNode> nodes) {}

    /**
     * Six nodes cut in three sides of two. Each side adds its own items to every cart and bids its
     * own amount on every key; one side removes a cart the others add to. The writes of a side
     * replicate within it; after the heal the copies meet in an order the seed decides.
     */
    static Written splitThreeWaysAndHeal(
            Simulation sim, String cartsMap, String bidsMap, BinaryOperator<Integer> bidFold) {
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < NODES; i++) nodes.add(sim.start());
        sim.awaitMembers(NODES, nodes.toArray(SimNode[]::new));
        LegioMap<String, Set<String>> carts = nodes.getFirst().map(cartsMap);
        LegioMap<String, Integer> bids = nodes.getFirst().map(bidsMap);
        Map<String, Object> expected = new HashMap<>();
        for (int k = 0; k < KEYS; k++) {
            carts.put("cart-" + k, new TreeSet<>(List.of("base")));
            bids.put("bid-" + k, 0);
        }
        sim.runFor(Duration.ofSeconds(2));

        List<List<SimNode>> sides = List.of(nodes.subList(0, 2), nodes.subList(2, 4), nodes.subList(4, 6));
        for (int a = 0; a < sides.size(); a++) {
            for (int b = a + 1; b < sides.size(); b++) sim.partition(sides.get(a), sides.get(b));
        }
        for (List<SimNode> side : sides) sim.awaitMembers(2, side.toArray(SimNode[]::new));

        var random = new java.util.Random(sim.seed());
        int[] amounts = {random.nextInt(1000), random.nextInt(1000), random.nextInt(1000)};
        for (int k = 0; k < KEYS; k++) {
            // what the copies merge: each side's cart as it left it (a side without copy starts empty)
            TreeSet<String> all = new TreeSet<>();
            Integer bid = null;
            for (int s = 0; s < sides.size(); s++) {
                // either node of the side writes: the key's primary may be the other one
                SimNode writer = sides.get(s).get(random.nextInt(2));
                LegioMap<String, Set<String>> sideCarts = writer.map(cartsMap);
                String cart = "cart-" + k;
                if (k == 0 && s == 0) {
                    sideCarts.remove(cart); // a removal is the empty cart: the other sides' items stay
                } else {
                    for (int j = 0; j < 2; j++) {
                        TreeSet<String> items =
                                new TreeSet<>(Objects.requireNonNullElseGet(sideCarts.get(cart), Set::<String>of));
                        items.add("s" + s + "-item" + j);
                        sideCarts.put(cart, items);
                    }
                    all.addAll(sideCarts.get(cart));
                }
                int amount = amounts[s] + k;
                writer.<String, Integer>map(bidsMap).put("bid-" + k, amount);
                bid = bid == null ? amount : bidFold.apply(bid, amount);
            }
            expected.put("cart-" + k, all);
            expected.put("bid-" + k, bid);
        }
        sim.heal();
        sim.awaitMembers(NODES, nodes.toArray(SimNode[]::new));
        return new Written(expected, nodes);
    }

    /**
     * The first key, on some member or copy, that does not hold its expected value within 60 s of
     * virtual time; {@code null} once every member reads it and every active copy holds it.
     */
    static String awaitConvergence(Simulation sim, Written written, String cartsMap, String bidsMap) {
        String mismatch = null;
        for (int attempt = 0; attempt < 60; attempt++) {
            mismatch = firstMismatch(written, cartsMap, bidsMap);
            if (mismatch == null) return null;
            sim.runFor(Duration.ofSeconds(1));
        }
        return mismatch;
    }

    private static String firstMismatch(Written written, String cartsMap, String bidsMap) {
        for (var e : written.expected().entrySet()) {
            String key = e.getKey();
            String map = key.startsWith("cart-") ? cartsMap : bidsMap;
            for (SimNode n : written.nodes()) {
                Object read = n.map(map).get(key);
                if (!e.getValue().equals(read))
                    return n + " reads " + key + " = " + read + ", expected " + e.getValue();
                var partitions = n.node().partitions();
                var serializer = n.node().serializer();
                byte[] stored = serializer.toBytes(key);
                int p = partitions.partitionOf(stored);
                if (partitions.state(p) != ReplicaState.ACTIVE) continue;
                Versioned copy = STORES.get().get(n.host()).get(p, map, stored);
                Object held = copy == null || copy.removed() ? null : serializer.fromBytes(copy.value());
                if (!e.getValue().equals(held)) {
                    return "the copy of " + n + " holds " + key + " = " + held + ", expected " + e.getValue();
                }
            }
        }
        return null;
    }

    @Test
    void everyCopyConvergesToTheResolversResultAfterAThreeWaySplit() {
        var resolvers = Map.<String, ConflictResolver<?, ?>>of(
                CARTS, union(), BIDS, ConflictResolver.<String, Integer>highest(Integer::compare));
        Seeds.Scenario scenario = sim -> {
            Written written = splitThreeWaysAndHeal(sim, CARTS, BIDS, Math::max);
            assertNull(awaitConvergence(sim, written, CARTS, BIDS));
        };
        Seeds.seeds(SEEDS).forEach(seed -> Seeds.runOne(seed, setup(resolvers), scenario));
    }

    /**
     * The counter-proof: a resolver that is not associative (the mean of two bids) gives copies
     * that depend on the order they met in, not the mean of the bids in the order they were made;
     * the same check catches it.
     */
    @Test
    void aResolverThatIsNotAssociativeDoesNotConverge() {
        ConflictResolver<String, Integer> mean = ConflictResolver.merging((a, b) -> (a + b) / 2);
        var resolvers = Map.<String, ConflictResolver<?, ?>>of(CARTS, union(), BIDS, mean);
        int caught = 0;
        for (long seed = 1; seed <= 10; seed++) {
            try {
                Seeds.runOne(seed, setup(resolvers), sim -> {
                    Written written = splitThreeWaysAndHeal(sim, CARTS, BIDS, (a, b) -> (a + b) / 2);
                    assertNull(awaitConvergence(sim, written, CARTS, BIDS));
                });
            } catch (AssertionError expected) {
                caught++;
            }
        }
        assertTrue(caught > 0, "a mean merged in any order cannot match the mean in write order on every seed");
    }

    /** The same split without resolver: the latest write of each cart wins, the other sides' items are lost. */
    @Test
    void withoutResolverTheLatestCartWinsAndItemsAreLost() {
        for (long seed = 1; seed <= 3; seed++) {
            Seeds.runOne(seed, setup(Map.of()), sim -> {
                Written written = splitThreeWaysAndHeal(sim, CARTS, BIDS, Math::max);
                Map<String, Object> carts = new HashMap<>(written.expected());
                carts.keySet().removeIf(key -> !key.startsWith("cart-"));
                String mismatch = awaitConvergence(sim, new Written(carts, written.nodes()), CARTS, BIDS);
                assertTrue(mismatch != null && mismatch.contains("cart-"), String.valueOf(mismatch));
            });
        }
    }

    /**
     * Without a resolver, or with {@link ConflictResolver#latestWins()} named, a seed runs exactly
     * the same steps: the default path is untouched.
     */
    @Test
    void latestWinsNamedRunsExactlyLikeNoResolver() {
        Seeds.Scenario scenario = sim -> {
            Written written = splitThreeWaysAndHeal(sim, CARTS, BIDS, Math::max);
            sim.runFor(Duration.ofSeconds(10));
            assertNotEquals(null, written);
        };
        for (long seed = 1; seed <= 5; seed++) {
            long plain = Seeds.runOne(seed, setup(Map.of()), scenario);
            long named = Seeds.runOne(
                    seed,
                    setup(Map.of(CARTS, ConflictResolver.latestWins(), BIDS, ConflictResolver.latestWins())),
                    scenario);
            assertEquals(plain, named, "seed " + seed);
        }
    }

    /** The store behind {@link #writeBehindStoresTheMergedCart}. */
    private static final AtomicReference<SimulatedMapStoreTest.RecordingStore<String, Set<String>>> CART_STORE =
            new AtomicReference<>();

    /** A merged value of a write-behind map reaches the store: the members queue it like a write. */
    @Test
    void writeBehindStoresTheMergedCart() {
        Seeds.check(
                sim -> {
                    var store = new SimulatedMapStoreTest.RecordingStore<String, Set<String>>();
                    CART_STORE.set(store);
                    return sim.nodes(c -> c.partitionCount(16)
                            .antiEntropyInterval(Duration.ofSeconds(2))
                            .map(
                                    CARTS,
                                    MapConfig.builder()
                                            .conflictResolver(union())
                                            .store(MapStoreConfig.builder(store)
                                                    .writeDelay(Duration.ofSeconds(1))
                                                    .build())
                                            .build()));
                },
                sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    sim.awaitMembers(2, a, b);
                    sim.partition(List.of(a), List.of(b));
                    sim.awaitMembers(1, a);
                    sim.awaitMembers(1, b);
                    a.<String, Set<String>>map(CARTS).put("cart", new TreeSet<>(List.of("apple")));
                    b.<String, Set<String>>map(CARTS).put("cart", new TreeSet<>(List.of("pear")));
                    sim.heal();
                    sim.awaitMembers(2, a, b);
                    var both = new TreeSet<>(List.of("apple", "pear"));
                    sim.await(
                            "the merged cart is read and stored",
                            () -> both.equals(a.map(CARTS).get("cart"))
                                    && both.equals(CART_STORE.get().row("cart")),
                            Duration.ofSeconds(60));
                });
    }
}
