package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.EntryEvent.Type;
import io.fginc.legio.EntryListener;
import io.fginc.legio.EventsLost;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.ListenerRegistration;
import io.fginc.legio.MapConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.spi.KeyProvider;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * Entry listeners on simulated nodes: kinds of events, values, local listeners, expiry, eviction,
 * encryption, and, over many seeds ({@link Seeds}), crashes and rebalancing: per key in order,
 * nothing lost silently.
 */
class SimulatedEntryListenerTest {

    private static final AtomicInteger SEEDS_WITH_LOSS = new AtomicInteger();
    private static final AtomicInteger LOST_REPORTS = new AtomicInteger();
    private static final AtomicInteger REWRITES = new AtomicInteger();

    /** Collects what a listener receives. */
    static final class Recorder<K, V> implements EntryListener<K, V> {
        final List<EntryEvent<K, V>> events = new ArrayList<>();
        final List<EventsLost> lost = new ArrayList<>();

        @Override
        public synchronized void onEvent(EntryEvent<K, V> event) {
            events.add(event);
        }

        @Override
        public synchronized void onLost(EventsLost loss) {
            lost.add(loss);
        }

        synchronized List<EntryEvent<K, V>> events() {
            return List.copyOf(events);
        }

        synchronized List<EventsLost> lost() {
            return List.copyOf(lost);
        }

        synchronized int size() {
            return events.size();
        }
    }

    @Test
    void everyKindOfChangeReachesAMapWideListenerInOrder() {
        try (var sim = Simulation.builder(3).build()) {
            List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start());
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            LegioMap<String, Integer> onA = nodes.get(0).map("m");
            Recorder<String, Integer> withValues = new Recorder<>();
            Recorder<String, Integer> keysOnly = new Recorder<>();
            ListenerRegistration first = onA.addEntryListener(withValues, true);
            ListenerRegistration second = nodes.get(2).<String, Integer>map("m").addEntryListener(keysOnly, false);

            LegioMap<String, Integer> onB = nodes.get(1).map("m");
            onB.put("k", 1);
            onB.put("k", 2);
            onB.remove("k");
            onB.putIfAbsent("x", 7);
            onB.remove("absent");
            sim.await("events", () -> withValues.size() == 4 && keysOnly.size() == 4, Duration.ofSeconds(10));

            List<EntryEvent<String, Integer>> got = withValues.events();
            assertEquals(new EntryEvent<>(Type.ADDED, "m", "k", null, 1), got.get(0));
            assertEquals(new EntryEvent<>(Type.UPDATED, "m", "k", 1, 2), got.get(1));
            assertEquals(new EntryEvent<>(Type.REMOVED, "m", "k", 2, null), got.get(2));
            assertEquals(new EntryEvent<>(Type.ADDED, "m", "x", null, 7), got.get(3));
            assertEquals(
                    new EntryEvent<>(Type.UPDATED, "m", "k", null, null),
                    keysOnly.events().get(1));
            assertTrue(withValues.lost().isEmpty() && keysOnly.lost().isEmpty());
            assertEquals(2, onA.stats().listeners(), "listeners registered in the cluster");
            assertEquals(8, onA.stats().events(), "events sent, one per listener");

            first.close();
            second.close();
            onB.put("after", 1);
            sim.runFor(Duration.ofSeconds(2));
            assertEquals(4, withValues.size(), "a closed listener gets nothing");
            assertEquals(0, onA.stats().listeners());
        }
    }

    @Test
    void localListenersGetTheKeysTheirMemberIsPrimaryForOnce() {
        try (var sim = Simulation.builder(4).build()) {
            List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start());
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            Map<SimNode, Recorder<String, Integer>> recorders = new HashMap<>();
            for (SimNode n : nodes) {
                Recorder<String, Integer> r = new Recorder<>();
                n.<String, Integer>map("m").addLocalEntryListener(r, false);
                recorders.put(n, r);
            }
            LegioMap<String, Integer> map = nodes.getFirst().map("m");
            for (int i = 0; i < 100; i++) {
                map.set("k" + i, i);
            }
            sim.await(
                    "local events",
                    () -> recorders.values().stream().mapToInt(Recorder::size).sum() == 100,
                    Duration.ofSeconds(10));
            Set<String> seen = new HashSet<>();
            for (SimNode n : nodes) {
                for (EntryEvent<String, Integer> e : recorders.get(n).events()) {
                    assertTrue(seen.add(e.key()), "once: " + e.key());
                    int p = n.node()
                            .partitions()
                            .partitionOf(n.node().serializer().toBytes(e.key()));
                    assertTrue(n.node().partitions().isPrimary(p), e.key() + " primary on " + n);
                    assertNull(e.newValue());
                }
            }
            assertEquals(100, seen.size());
        }
    }

    @Test
    void expiriesAndEvictionsAreEvents() {
        try (var sim = Simulation.builder(5)
                .nodes(b -> b.map("cache", MapConfig.builder().maxSize(271).build()))
                .build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            Recorder<String, Integer> sessions = new Recorder<>();
            Recorder<String, Integer> cache = new Recorder<>();
            a.<String, Integer>map("sessions").addEntryListener(sessions, true);
            a.<String, Integer>map("cache").addEntryListener(cache, false);
            b.<String, Integer>map("sessions").put("s", 1, Duration.ofMillis(300));
            sim.await(
                    "expired",
                    () -> sessions.events().stream().anyMatch(e -> e.type() == Type.EXPIRED),
                    Duration.ofSeconds(10));
            assertEquals(
                    new EntryEvent<>(Type.EXPIRED, "sessions", "s", 1, null),
                    sessions.events().getLast());
            LegioMap<String, Integer> onB = b.map("cache");
            for (int i = 0; i < 2000; i++) {
                onB.set("c" + i, i);
            }
            sim.await(
                    "evicted",
                    () -> cache.events().stream().anyMatch(e -> e.type() == Type.EVICTED),
                    Duration.ofSeconds(10));
        }
    }

    @Test
    void anEncryptedMapDeliversPlainKeysAndValuesToTheJvmWithTheKeys() {
        Random random = new Random(46);
        byte[] key = new byte[KeyProvider.KEY_BYTES];
        byte[] hmac = new byte[KeyProvider.KEY_BYTES];
        random.nextBytes(key);
        random.nextBytes(hmac);
        KeyProvider keys =
                KeyProvider.builder().key("k1", key).current("k1").hmacKey(hmac).build();
        UnaryOperator<LegioConfig.Builder> nodes = c -> c.keyProvider(keys)
                .map("accounts", MapConfig.builder().encrypted(true).build())
                .map(
                        "values",
                        MapConfig.builder().encrypted(true).encryptKeys(false).build());
        try (var sim = Simulation.builder(6).nodes(nodes).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            for (String map : List.of("accounts", "values")) {
                Recorder<String, Integer> withValues = new Recorder<>();
                Recorder<String, Integer> keysOnly = new Recorder<>();
                a.<String, Integer>map(map).addEntryListener(withValues, true);
                a.<String, Integer>map(map).addEntryListener(keysOnly, false);
                LegioMap<String, Integer> onB = b.map(map);
                onB.put("alice", 10);
                onB.put("alice", 12);
                onB.remove("alice");
                sim.await("events", () -> withValues.size() == 3 && keysOnly.size() == 3, Duration.ofSeconds(10));
                assertEquals(
                        new EntryEvent<>(Type.UPDATED, map, "alice", 10, 12),
                        withValues.events().get(1));
                assertEquals(
                        new EntryEvent<>(Type.REMOVED, map, "alice", null, null),
                        keysOnly.events().get(2));
            }
        }
    }

    /**
     * Two writers update their own keys with increasing values while a member crashes at an
     * instant drawn from the seed. A listener on a surviving member sees each key's values in
     * increasing order, never twice; every acknowledged write is either seen or covered by a loss
     * reported for its partition; and the last value of each key is seen unless its partition
     * reported a loss.
     */
    @Test
    void noAcknowledgedWriteIsMissedSilentlyThroughACrash() {
        Seeds.check(sim -> run(sim, false));
        report("crash: seeds with a reported loss " + SEEDS_WITH_LOSS.get() + ", loss reports " + LOST_REPORTS.get()
                + ", writes retried after a change of primary " + REWRITES.get());
    }

    /**
     * The same while a member joins and another leaves gracefully: partitions change primary with
     * their copies handed over, and no event is lost.
     */
    @Test
    void noEventIsLostWhileMembersJoinAndLeaveGracefully() {
        Seeds.check(sim -> run(sim, true));
    }

    private static void report(String text) {
        System.getLogger(SimulatedEntryListenerTest.class.getName()).log(System.Logger.Level.INFO, text);
    }

    private static void run(Simulation sim, boolean graceful) {
        List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start(), sim.start()));
        sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        SimNode listening = nodes.getFirst();
        Recorder<String, Integer> recorder = new Recorder<>();
        listening.<String, Integer>map("m").addEntryListener(recorder, true);

        int keys = 10;
        int writes = 40;
        Map<String, List<Integer>> acknowledged = new HashMap<>();
        AtomicInteger done = new AtomicInteger();
        List<SimNode> writers = List.of(nodes.get(0), nodes.get(1));
        for (int w = 0; w < writers.size(); w++) {
            SimNode writer = writers.get(w);
            String prefix = "w" + w + "-";
            for (int k = 0; k < keys; k++) {
                acknowledged.put(prefix + k, new ArrayList<>());
            }
            LegioMap<String, Integer> map = writer.map("m");
            writer.run("writes", () -> {
                for (int i = 1; i <= writes; i++) {
                    String key = prefix + (i % keys);
                    try {
                        map.put(key, i);
                        synchronized (acknowledged) {
                            acknowledged.get(key).add(i);
                        }
                    } catch (RuntimeException e) {
                        // no primary in time: not acknowledged
                    }
                }
                done.incrementAndGet();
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
        sim.await("writers done", () -> done.get() == writers.size(), Duration.ofMinutes(2));
        sim.awaitMembers(alive.size(), alive.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, listening, Redundancy.SAFE);

        LegioMap<String, Integer> map = listening.map("m");
        Map<String, Integer> last = new HashMap<>();
        for (String key : acknowledged.keySet()) {
            last.put(key, map.get(key));
        }
        // Wait for every key's last value, or a loss on its partition.
        sim.await(
                "events settle",
                () -> {
                    Set<Integer> lostPartitions = lostPartitions(recorder);
                    Map<String, Integer> seenLast = new HashMap<>();
                    for (EntryEvent<String, Integer> e : recorder.events()) {
                        seenLast.put(e.key(), e.newValue());
                    }
                    for (Map.Entry<String, Integer> e : last.entrySet()) {
                        if (e.getValue() != null
                                && !e.getValue().equals(seenLast.get(e.getKey()))
                                && !lostPartitions.contains(partitionOf(listening, e.getKey()))) {
                            return false;
                        }
                    }
                    return true;
                },
                Duration.ofSeconds(30));

        Set<Integer> lostPartitions = lostPartitions(recorder);
        Map<String, Set<Integer>> seen = new HashMap<>();
        Map<String, Integer> previous = new HashMap<>();
        for (EntryEvent<String, Integer> e : recorder.events()) {
            Integer before = previous.put(e.key(), e.newValue());
            // A put retried after a change of primary writes its value a second time: an event of
            // its own, from the same value, or from none when the first try never reached the new
            // primary (it was not acknowledged).
            boolean rewrite = e.newValue().equals(before) && (before.equals(e.oldValue()) || e.type() == Type.ADDED);
            assertTrue(
                    before == null || e.newValue() > before || rewrite,
                    e.key() + ": " + e + " after " + before + " (order per key, no duplicate)");
            if (rewrite) {
                REWRITES.incrementAndGet();
            }
            seen.computeIfAbsent(e.key(), k -> new HashSet<>()).add(e.newValue());
        }
        for (Map.Entry<String, List<Integer>> e : acknowledged.entrySet()) {
            if (lostPartitions.contains(partitionOf(listening, e.getKey()))) {
                continue;
            }
            for (int value : e.getValue()) {
                assertTrue(
                        seen.getOrDefault(e.getKey(), Set.of()).contains(value),
                        e.getKey() + "=" + value + " acknowledged, neither seen nor reported lost");
            }
        }
        if (graceful) {
            assertEquals(List.of(), recorder.lost(), "no loss when members join and leave gracefully");
        } else if (!recorder.lost().isEmpty()) {
            SEEDS_WITH_LOSS.incrementAndGet();
            LOST_REPORTS.addAndGet(recorder.lost().size());
        }
    }

    private static Set<Integer> lostPartitions(Recorder<?, ?> recorder) {
        Set<Integer> partitions = new HashSet<>();
        for (EventsLost l : recorder.lost()) {
            partitions.add(l.partition());
        }
        return partitions;
    }

    private static int partitionOf(SimNode node, String key) {
        return node.node().partitions().partitionOf(node.node().serializer().toBytes(key));
    }
}
