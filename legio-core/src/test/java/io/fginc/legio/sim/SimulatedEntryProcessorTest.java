package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryProcessor;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import org.junit.jupiter.api.Test;

/**
 * Entry processors on simulated nodes: atomic read-modify-write on the primary, the new value on
 * the backups, failures, batches, consistency levels, and crashes over many seeds ({@link Seeds}).
 */
class SimulatedEntryProcessorTest {

    private static final int KEYS = 12;
    private static final int INCREMENTS = 30;
    private static final AtomicInteger CRASHED_MID_RUN = new AtomicInteger();
    /** Seeds where an entry of executeOnEntries ran twice. */
    private static final AtomicInteger ENTRY_UNKNOWN = new AtomicInteger();
    /** Seeds where an increment reported an unknown outcome (or no quorum), by level. */
    private static final AtomicInteger DEFAULT_UNKNOWN = new AtomicInteger();

    private static final AtomicInteger QUORUM_UNKNOWN = new AtomicInteger();

    /** Adds one to the counter, 0 when absent; returns the new count. */
    private static final EntryProcessor<String, Integer, Integer> INCREMENT = entry -> {
        int next = (entry.exists() ? entry.value() : 0) + 1;
        entry.setValue(next);
        return next;
    };

    @Test
    void aProcessorChangesTheEntryOnItsPrimaryAndTheBackupGetsTheValue() {
        try (var sim = Simulation.builder(5).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, Integer> onA = a.map("stock");
            onA.put("apples", 10);

            int left = b.<String, Integer>map("stock").executeOnKey("apples", entry -> {
                entry.setValue(entry.value() - 3);
                return entry.value();
            });
            assertEquals(7, left);
            assertEquals(7, onA.get("apples"));
            assertEquals(7, onA.withConsistency(Consistency.ALL).get("apples"), "the backup holds the new value");

            assertEquals(1, onA.executeOnKey("pears", INCREMENT), "an absent key is seen as absent");
            assertNull(onA.executeOnKey("pears", entry -> {
                entry.remove();
                return null;
            }));
            assertFalse(onA.containsKey("pears"));
            assertEquals("apples", onA.executeOnKey("apples", EntryProcessor.Entry::key), "a read-only processor");
            assertEquals(4, a.map("stock").stats().processorRuns(), "processor runs are counted");
        }
    }

    @Test
    void aDeployedProcessorRunsInItsApplicationOnThePrimary() {
        try (var sim = Simulation.builder(9).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            assertTrue(a.applications().deploy("tools-v1", Map.of("tools.Marker", new byte[] {(byte) 0xCA})));
            LegioMap<String, Integer> map = a.map("m");
            EntryProcessor<String, Integer, Integer> deployed = a.applications().processor("tools-v1", INCREMENT);
            for (int i = 0; i < 20; i++) {
                assertEquals(i / 4 + 1, map.executeOnKey("k" + (i % 4), deployed));
            }
            assertEquals(5, map.get("k0"));
            LegioException unknown = assertThrows(
                    LegioException.class,
                    () -> map.executeOnKey("k0", a.applications().processor("missing", INCREMENT)));
            assertTrue(unknown.getMessage().contains("missing"), unknown.getMessage());
        }
    }

    @Test
    void anExceptionOfTheProcessorWritesNothingAndReachesTheCaller() {
        try (var sim = Simulation.builder(6).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<String, Integer> map = a.map("stock");
            map.put("apples", 10);
            IllegalStateException thrown = assertThrows(
                    IllegalStateException.class,
                    () -> map.executeOnKey("apples", entry -> {
                        entry.setValue(0);
                        throw new IllegalStateException("out of stock");
                    }));
            assertEquals("out of stock", thrown.getMessage());
            assertEquals(10, map.get("apples"));
            LegioException checked = assertThrows(
                    LegioException.class,
                    () -> map.executeOnKey("apples", entry -> {
                        throw new java.io.IOException("disk");
                    }));
            assertInstanceOf(java.io.IOException.class, checked.getCause());
        }
    }

    @Test
    void batchesRunOnEveryKeyOnceAndSkipRemovedEntries() {
        try (var sim = Simulation.builder(7).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            LegioMap<String, Integer> map = a.map("counters");
            for (int i = 0; i < 100; i++) {
                map.put("k" + i, i);
            }
            Map<String, Integer> some =
                    b.<String, Integer>map("counters").executeOnKeys(Set.of("k1", "k2", "new"), INCREMENT);
            assertEquals(Map.of("k1", 2, "k2", 3, "new", 1), some);

            Map<String, Integer> all = c.<String, Integer>map("counters").executeOnEntries(INCREMENT);
            assertEquals(101, all.size());
            assertEquals(3, map.get("k1"));
            assertEquals(100, map.get("k99"));
            assertEquals(101, a.map("counters").stats().processorRuns() - 3, "one run per entry");

            map.remove("new");
            assertEquals(
                    100,
                    b.<String, Integer>map("counters")
                            .executeOnEntries(INCREMENT)
                            .size());

            LegioException failed = assertThrows(
                    LegioException.class,
                    () -> map.executeOnKeys(Set.of("k1", "k2", "k3"), entry -> {
                        if (!entry.key().equals("k2")) throw new IllegalArgumentException(entry.key());
                        entry.setValue(-1);
                        return 0;
                    }));
            assertTrue(failed.getMessage().contains("2 of 3"), failed.getMessage());
            assertEquals(1, failed.getSuppressed().length);
            assertEquals(-1, map.get("k2"), "the keys that succeeded kept their change");
        }
    }

    @Test
    void explicitLevelsCountTheCopiesThatTookTheNewValue() {
        try (var sim = Simulation.builder(8).nodes(b -> b.backupCount(2)).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<String, Integer> map = a.map("m");
            assertEquals(1, map.withConsistency(Consistency.QUORUM).executeOnKey("k", INCREMENT));
            assertThrows(
                    LegioException.class,
                    () -> map.withConsistency(Consistency.ALL).executeOnKey("k", INCREMENT));
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            int now = map.withConsistency(Consistency.ALL).executeOnKey("k", INCREMENT);
            assertTrue(now >= 2, "ALL ran once the third copy exists: " + now);
            assertEquals(
                    now,
                    c.<String, Integer>map("m").withConsistency(Consistency.ALL).get("k"));
            assertEquals(
                    Map.of("k", now + 1), map.withConsistency(Consistency.ALL).executeOnKeys(Set.of("k"), INCREMENT));
        }
    }

    /**
     * Two clients increment counters with a processor while a third member crashes at an instant
     * drawn from the seed. Every acknowledged increment survives, and none runs twice: an increment
     * whose answer the crash lost reports an unknown outcome instead of running again on the new
     * primary, whatever the level. At QUORUM with two backups, every copy agrees.
     */
    @Test
    void incrementsSurviveACrashOfThePrimary() {
        Seeds.check(sim -> crashDuringIncrements(sim, null));
        int seeds = Seeds.count();
        assertTrue(
                seeds < 10 || CRASHED_MID_RUN.get() >= seeds / 2,
                "the crash fell during the run for " + CRASHED_MID_RUN.get() + " of " + seeds + " seeds");
        report("crash during the run: " + CRASHED_MID_RUN.get() + "/" + seeds + " seeds, a seed with an unknown"
                + " outcome: " + DEFAULT_UNKNOWN.get());
    }

    @Test
    void quorumIncrementsSurviveACrashOfThePrimary() {
        Seeds.check(b -> b.nodes(c -> c.backupCount(2)), sim -> crashDuringIncrements(sim, Consistency.QUORUM));
        report("QUORUM: a seed with an unknown outcome: " + QUORUM_UNKNOWN.get());
    }

    private static void report(String text) {
        System.getLogger(SimulatedEntryProcessorTest.class.getName()).log(System.Logger.Level.INFO, text);
    }

    /**
     * Every entry is processed while a member crashes, never twice: the call either returns every
     * entry processed once, or reports an unknown outcome, and then no entry ran more than once.
     */
    @Test
    void executeOnEntriesVisitsEveryEntryWhileAMemberCrashes() {
        Seeds.check(sim -> {
            List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start(), sim.start());
            sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            LegioMap<String, Integer> map = nodes.getFirst().map("all");
            for (int i = 0; i < 200; i++) {
                map.set("k" + i, 0);
            }
            java.util.concurrent.atomic.AtomicReference<Map<String, Integer>> done =
                    new java.util.concurrent.atomic.AtomicReference<>();
            java.util.concurrent.atomic.AtomicReference<UnknownOutcomeException> unknown =
                    new java.util.concurrent.atomic.AtomicReference<>();
            nodes.getFirst().run("process all", () -> {
                try {
                    done.set(map.executeOnEntries(INCREMENT));
                } catch (UnknownOutcomeException e) {
                    unknown.set(e);
                }
            });
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 3000) * 1000L));
            nodes.getLast().crash();
            sim.await("processed", () -> done.get() != null || unknown.get() != null, Duration.ofMinutes(2));
            Map<String, Integer> result = done.get();
            if (result == null) {
                ENTRY_UNKNOWN.incrementAndGet();
            } else {
                assertEquals(200, result.size());
            }
            for (int i = 0; i < 200; i++) {
                int value = map.get("k" + i);
                if (result != null) {
                    assertEquals(1, value, "k" + i + " processed " + value + " times");
                    assertEquals(1, result.get("k" + i), "k" + i + " returned");
                } else {
                    assertTrue(value == 0 || value == 1, "k" + i + " processed " + value + " times");
                }
            }
        });
        report("executeOnEntries: a seed with an unknown outcome: " + ENTRY_UNKNOWN.get());
    }

    private static void crashDuringIncrements(Simulation sim, Consistency level) {
        List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start(), sim.start());
        sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        SimNode victim = nodes.getLast();
        AtomicIntegerArray attempted = new AtomicIntegerArray(KEYS);
        AtomicIntegerArray acknowledged = new AtomicIntegerArray(KEYS);
        AtomicInteger done = new AtomicInteger();
        AtomicInteger unknown = new AtomicInteger();
        List<SimNode> clients = nodes.subList(0, 2);
        for (int c = 0; c < clients.size(); c++) {
            SimNode client = clients.get(c);
            int offset = c * 5;
            LegioMap<String, Integer> map = level == null
                    ? client.map("counters")
                    : client.<String, Integer>map("counters").withConsistency(level);
            client.run("increments", () -> {
                for (int i = 0; i < INCREMENTS; i++) {
                    int k = (i * 7 + offset) % KEYS;
                    attempted.incrementAndGet(k);
                    try {
                        map.executeOnKey("c" + k, INCREMENT);
                        acknowledged.incrementAndGet(k);
                    } catch (LegioException e) {
                        unknown.incrementAndGet(); // unknown outcome or no quorum: counted as attempted only
                    }
                }
                done.incrementAndGet();
            });
        }
        sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 6000) * 1000L));
        if (done.get() < clients.size()) {
            CRASHED_MID_RUN.incrementAndGet();
        }
        victim.crash();
        sim.await("clients done", () -> done.get() == clients.size(), Duration.ofMinutes(2));
        sim.awaitMembers(3, nodes.subList(0, 3).toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);

        LegioMap<String, Integer> map = nodes.getFirst().map("counters");
        Map<String, Integer> values = new HashMap<>();
        List<String> wrong = new ArrayList<>();
        for (int k = 0; k < KEYS; k++) {
            Integer value = map.get("c" + k);
            int v = value == null ? 0 : value;
            values.put("c" + k, v);
            if (v < acknowledged.get(k) || v > attempted.get(k)) {
                wrong.add("c" + k + "=" + v + " (acknowledged " + acknowledged.get(k) + ", attempted "
                        + attempted.get(k) + ")");
            }
            if (level != null) {
                assertEquals(value, map.withConsistency(Consistency.ALL).get("c" + k), "copies of c" + k);
            }
        }
        assertTrue(wrong.isEmpty(), "counters out of bounds: " + wrong + " in " + values);
        if (unknown.get() > 0) {
            (level == null ? DEFAULT_UNKNOWN : QUORUM_UNKNOWN).incrementAndGet();
        }
    }
}
