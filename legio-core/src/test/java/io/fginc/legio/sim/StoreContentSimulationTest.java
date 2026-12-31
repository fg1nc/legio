package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.sim.SimulatedMapStoreTest.RecordingStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * One client mixes set, delete, evict, putTransient, clear, destroy and flush on a write-behind
 * map. At the end the store holds exactly the last durable write of each key, and a read gives what the
 * contract says.
 */
class StoreContentSimulationTest {

    private static void mix(Simulation sim, RecordingStore<String, Integer> store, boolean crash, boolean destroys) {
        SimNode[] nodes = new SimNode[4];
        for (int i = 0; i < 4; i++) nodes[i] = sim.start();
        sim.awaitMembers(4, nodes);
        SimulatedClusterTest.awaitRedundancy(sim, nodes[0], Redundancy.SAFE);
        LegioMap<String, Integer> map = nodes[0].map("m");
        Map<String, Integer> durable = new HashMap<>(); // absent = deleted or never written
        Map<String, Integer> memory = new HashMap<>(); // a transient value on top
        Set<String> uncertain = new HashSet<>();
        Set<String> memoryUncertain = new HashSet<>();
        AtomicBoolean done = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        List<String> wrong = new CopyOnWriteArrayList<>();
        int[] counts = new int[1];
        nodes[0].run("client", () -> {
            Random r = new Random(sim.seed() * 131);
            try {
                for (int i = 1; i <= 400; i++) {
                    String key = "k" + r.nextInt(40);
                    int op = r.nextInt(destroys ? 22 : 20);
                    try {
                        if (op < 8) {
                            try {
                                map.set(key, i);
                                durable.put(key, i);
                                memory.remove(key);
                                uncertain.remove(key);
                                memoryUncertain.remove(key);
                            } catch (LegioException e) {
                                uncertain.add(key);
                                throw e;
                            }
                        } else if (op < 11) {
                            try {
                                map.delete(key);
                                durable.remove(key);
                                memory.remove(key);
                                uncertain.remove(key);
                                memoryUncertain.remove(key);
                            } catch (LegioException e) {
                                uncertain.add(key);
                                throw e;
                            }
                        } else if (op < 14) {
                            try {
                                map.evict(key);
                                memory.remove(key);
                            } catch (LegioException e) {
                                memoryUncertain.add(key);
                                throw e;
                            }
                        } else if (op < 17) {
                            try {
                                map.putTransient(key, -i);
                                memory.put(key, -i);
                            } catch (LegioException e) {
                                memoryUncertain.add(key);
                                throw e;
                            }
                        } else if (op < 19) {
                            Integer read = map.get(key);
                            if (!uncertain.contains(key) && !memoryUncertain.contains(key)) {
                                Integer expected = memory.containsKey(key) ? memory.get(key) : durable.get(key);
                                if (!java.util.Objects.equals(expected, read))
                                    wrong.add("step " + i + " get " + key + " is " + read + ", expected " + expected);
                            }
                        } else if (op == 19) {
                            map.flush();
                            durable.forEach((k, v) -> {
                                if (!uncertain.contains(k) && !v.equals(store.row(k)))
                                    wrong.add("step after flush: " + k + " stored " + store.row(k) + ", durable " + v);
                            });
                        } else {
                            try {
                                if (op == 20) map.clear();
                                else nodes[0].memberApi().objects().destroy("map", "m");
                                memory.clear();
                            } catch (LegioException e) {
                                for (int k = 0; k < 40; k++) memoryUncertain.add("k" + k);
                                throw e;
                            }
                        }
                        counts[0]++;
                    } catch (LegioException refused) {
                        // the key is uncertain
                    }
                    if (r.nextInt(5) == 0) nodes[0].sleep(Duration.ofMillis(r.nextInt(30)));
                }
                // the end: everything stored
                for (int turn = 0; ; turn++) {
                    try {
                        map.flush();
                        break;
                    } catch (LegioException again) {
                        if (turn > 200) throw again;
                        nodes[0].sleep(Duration.ofSeconds(1));
                    }
                }
            } catch (Throwable t) {
                failure.set(t);
            } finally {
                done.set(true);
            }
        });
        if (crash) {
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 2_000)));
            nodes[1 + Math.floorMod(sim.seed(), 3)].crash();
        }
        sim.await("client done", done::get, Duration.ofMinutes(30));
        if (failure.get() != null) throw new AssertionError("client failed", failure.get());
        sim.runFor(Duration.ofSeconds(5));
        Map<String, String> bad = new TreeMap<>();
        for (int k = 0; k < 40; k++) {
            String key = "k" + k;
            if (uncertain.contains(key)) continue;
            Integer row = store.row(key);
            if (!java.util.Objects.equals(durable.get(key), row))
                bad.put(key, "stored " + row + ", last durable write " + durable.get(key));
        }
        assertEquals(Map.of(), bad, "the store, seed " + sim.seed());
        assertEquals(List.of(), new ArrayList<>(wrong), "during the run, seed " + sim.seed());
        Map<String, String> reads = new TreeMap<>();
        for (int k = 0; k < 40; k++) {
            String key = "k" + k;
            if (uncertain.contains(key) || memoryUncertain.contains(key)) continue;
            Integer expected = memory.containsKey(key) ? memory.get(key) : durable.get(key);
            Integer read = null;
            for (int turn = 0; ; turn++) {
                try {
                    read = map.get(key);
                    break;
                } catch (LegioException again) {
                    if (turn > 50) throw again;
                }
            }
            if (!java.util.Objects.equals(expected, read)) reads.put(key, "read " + read + ", expected " + expected);
        }
        assertEquals(Map.of(), reads, "the reads, seed " + sim.seed());
        assertTrue(counts[0] > 200, "few operations succeeded: " + counts[0]);
    }

    private static void run(boolean crash, boolean destroys, double failing) {
        AtomicReference<RecordingStore<String, Integer>> seeded = new AtomicReference<>();
        Seeds.check(
                b -> {
                    RecordingStore<String, Integer> store = new RecordingStore<>();
                    store.failing = failing;
                    seeded.set(store);
                    MapConfig behind = MapConfig.builder()
                            .store(MapStoreConfig.builder(store)
                                    .writeDelay(Duration.ofSeconds(2))
                                    .writeBatchSize(10)
                                    .build())
                            .build();
                    return b.nodes(c -> c.map("m", behind));
                },
                sim -> mix(sim, seeded.get(), crash, destroys));
    }

    @Test
    void theStoreHoldsTheLastDurableWrite() {
        run(false, false, 0);
    }

    @Test
    void theStoreHoldsTheLastDurableWriteWithDestructions() {
        run(false, true, 0);
    }

    @Test
    void theStoreHoldsTheLastDurableWriteThroughACrashAndAFailingStore() {
        run(true, true, 0.2);
    }
}
