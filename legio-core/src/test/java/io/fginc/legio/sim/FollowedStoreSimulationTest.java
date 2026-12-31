package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryPredicate;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.querycache.QueryCache;
import io.fginc.legio.querycache.QueryCache.State;
import io.fginc.legio.sim.SimulatedMapStoreTest.RecordingStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Two members mix the operations of a write-behind map that a view follows.
 * Then one last write per key: the store ends with it, and the view holds what the map holds.
 */
class FollowedStoreSimulationTest {

    private static final EntryPredicate<String, Integer> SOME = (key, value) -> value % 3 != 0;
    private static final Duration SOON = Duration.ofSeconds(60);
    private static final int KEYS = 60;

    private static void mixer(
            Simulation sim, SimNode node, int id, AtomicBoolean stopped, AtomicInteger running, AtomicInteger done) {
        node.run("mixer-" + id, () -> {
            Random r = new Random(sim.seed() * 17 + id);
            LegioMap<String, Integer> map = node.map("m");
            int next = 1;
            try {
                while (!stopped.get()) {
                    String key = "k" + r.nextInt(KEYS);
                    int value = id * 1_000_000 + next++;
                    try {
                        switch (r.nextInt(16)) {
                            case 0, 1 -> map.delete(key);
                            case 2, 3 -> map.evict(key);
                            case 4, 5 -> map.putTransient(key, value);
                            case 6, 7 -> map.get(key);
                            case 8 -> {
                                Set<String> keys = new HashSet<>();
                                for (int i = 0; i < 6; i++) keys.add("k" + r.nextInt(KEYS));
                                map.loadAll(keys, r.nextBoolean());
                            }
                            case 9 -> {
                                if (r.nextInt(6) == 0) map.loadAll();
                            }
                            case 10 -> {
                                if (r.nextInt(6) == 0) map.evictAll();
                            }
                            case 11 -> {
                                if (r.nextInt(4) == 0) map.flush();
                            }
                            case 12 -> {
                                if (r.nextInt(10) == 0) map.clear();
                            }
                            default -> map.set(key, value);
                        }
                        done.incrementAndGet();
                    } catch (LegioException | IllegalStateException refused) {
                        // a copy moving
                    }
                    if (r.nextInt(3) == 0) node.sleep(Duration.ofMillis(r.nextInt(12)));
                }
            } finally {
                running.decrementAndGet();
            }
        });
    }

    private static void mix(Simulation sim, RecordingStore<String, Integer> store, boolean crash) {
        List<SimNode> live = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start(), sim.start()));
        sim.awaitMembers(4, live.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, live.getFirst(), Redundancy.SAFE);
        SimNode a = live.get(0);
        SimNode b = live.get(1);
        LegioMap<String, Integer> map = a.map("m");
        AtomicBoolean stopped = new AtomicBoolean();
        AtomicInteger running = new AtomicInteger(2);
        AtomicInteger mixed = new AtomicInteger();
        mixer(sim, a, 1, stopped, running, mixed);
        mixer(sim, b, 2, stopped, running, mixed);
        sim.runFor(Duration.ofMillis(300));
        QueryCache<String, Integer> view = FollowSimulationTest.view("view", 100_000, f -> map.follow(SOME, f));
        sim.runFor(Duration.ofMillis(1_500 + Math.floorMod(sim.seed() * 7919, 2_000)));
        if (crash) {
            live.remove(2 + Math.floorMod(sim.seed(), 2)).crash();
            sim.runFor(Duration.ofSeconds(3));
        }
        stopped.set(true);
        sim.await("the mixers", () -> running.get() == 0, SOON);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean done = new AtomicBoolean();
        a.run("last", () -> {
            try {
                for (int k = 0; k < KEYS; k++) {
                    for (int turn = 0; ; turn++) {
                        try {
                            if (k % 2 == 0) map.set("k" + k, 9_000_000 + k);
                            else map.delete("k" + k);
                            break;
                        } catch (LegioException again) {
                            if (turn > 100) throw again;
                            a.sleep(Duration.ofMillis(200));
                        }
                    }
                }
                for (int turn = 0; ; turn++) {
                    try {
                        map.flush();
                        break;
                    } catch (LegioException again) {
                        if (turn > 200) throw again;
                        a.sleep(Duration.ofSeconds(1));
                    }
                }
            } catch (Throwable t) {
                failure.set(t);
            } finally {
                done.set(true);
            }
        });
        sim.await("the last writes", done::get, Duration.ofMinutes(30));
        if (failure.get() != null) throw new AssertionError("last writes failed, seed " + sim.seed(), failure.get());
        // Longer than the write delay: a late write of the mix would land now.
        sim.runFor(Duration.ofSeconds(15));
        Map<String, String> bad = new TreeMap<>();
        for (int k = 0; k < KEYS; k++) {
            Integer expected = k % 2 == 0 ? 9_000_000 + k : null;
            Integer row = store.row("k" + k);
            if (!java.util.Objects.equals(expected, row)) bad.put("k" + k, "stored " + row + ", expected " + expected);
            Integer read = map.get("k" + k);
            if (!java.util.Objects.equals(expected, read)) bad.put("k" + k + " read", read + ", expected " + expected);
        }
        assertEquals(Map.of(), bad, "the store and the reads, seed " + sim.seed());
        sim.await("a view ready", () -> view.state() == State.READY, SOON);
        sim.runFor(Duration.ofSeconds(12));
        sim.await("a view ready", () -> view.state() == State.READY, SOON);
        Map<String, Integer> matching = new TreeMap<>();
        for (var e : map.entrySet()) if (e.getValue() % 3 != 0) matching.put(e.getKey(), e.getValue());
        assertEquals(matching, new TreeMap<>(view.entries()), "the view, seed " + sim.seed());
        assertTrue(mixed.get() > 50, "the mix did little: " + mixed);
    }

    private static void run(boolean crash) {
        AtomicReference<RecordingStore<String, Integer>> seeded = new AtomicReference<>();
        Seeds.check(
                b -> {
                    RecordingStore<String, Integer> store = new RecordingStore<>();
                    seeded.set(store);
                    MapConfig behind = MapConfig.builder()
                            .store(MapStoreConfig.builder(store)
                                    .writeDelay(Duration.ofSeconds(2))
                                    .writeBatchSize(10)
                                    .build())
                            .build();
                    return b.nodes(c -> c.map("m", behind));
                },
                sim -> mix(sim, seeded.get(), crash));
    }

    @Test
    void theStoreAndTheViewAgreeAfterAConcurrentMix() {
        run(false);
    }

    @Test
    void theStoreAndTheViewAgreeAfterAConcurrentMixAndACrash() {
        run(true);
    }
}
