package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.NearCacheConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.sim.SimulatedMapStoreTest.RecordingStore;
import io.fginc.legio.spi.MapStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

/**
 * A write-behind map whose primary cannot keep a write, in the map or in the queue of its store: a write answered
 * as refused is neither readable, nor published, nor sent to the external store, and a write kept in the map
 * always reaches that store.
 */
class RefusedWriteBehindSimulationTest {

    private static final String MAP = "orders";
    private static final String QUEUE = "__legio.mapstore/" + MAP;
    private static final Duration DELAY = Duration.ofMillis(500);
    /** Longer than the write delay and the back-off of a store that failed a few times. */
    private static final Duration DRAINED = Duration.ofSeconds(10);

    private static MapConfig.Builder behind(MapStore<?, ?> store) {
        return MapConfig.builder()
                .store(MapStoreConfig.builder(store).writeDelay(DELAY).build());
    }

    /** Two members; on each, the maps {@code counted} names have room for {@code capacity} entries. */
    private static Simulation.Builder capped(
            Simulation.Builder setup, MapConfig map, List<CappedStore> stores, int capacity, String counted) {
        return setup.nodes(c -> c.partitionCount(16).map(MAP, map).partitionStore(n -> {
            CappedStore store = new CappedStore(n, capacity, counted::equals);
            stores.add(store);
            return store;
        }));
    }

    @Test
    void aWriteTheQueueHasNoRoomForChangesNothing() {
        List<CappedStore> stores = new CopyOnWriteArrayList<>();
        RecordingStore<String, Integer> database = new RecordingStore<>();
        MapConfig map = behind(database).nearCache(NearCacheConfig.DEFAULT).build();
        Seeds.check(
                setup -> {
                    stores.clear();
                    database.rows.clear();
                    database.history.clear();
                    return capped(setup, map, stores, 0, QUEUE);
                },
                sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    sim.awaitMembers(2, a, b);
                    List<EntryEvent<String, Integer>> events = new CopyOnWriteArrayList<>();
                    b.<String, Integer>map(MAP).addEntryListener(events::add, true);
                    LegioMap<String, Integer> orders = a.map(MAP);

                    Map<String, Integer> batch = new LinkedHashMap<>();
                    for (int i = 0; i < 20; i++) {
                        String key = "o" + i;
                        batch.put(key, i);
                        assertRefused(() -> orders.set(key, 1));
                        assertRefused(() -> orders.put(key, 1));
                        assertRefused(() -> orders.putIfAbsent(key, 1));
                        assertRefused(() -> orders.executeOnKey(key, e -> {
                            e.setValue(1);
                            return null;
                        }));
                    }
                    assertRefused(() -> orders.putAll(batch));
                    for (SimNode node : List.of(a, b)) {
                        LegioMap<String, Integer> seen = node.map(MAP);
                        for (String key : batch.keySet()) assertNull(seen.get(key), key + " read on " + node.host());
                        assertEquals(0, seen.size());
                    }
                    sim.runFor(Duration.ofMinutes(1)); // the copies compare meanwhile
                    assertEquals(0, orders.size());
                    assertEquals(List.of(), events);
                    assertTrue(database.rows.isEmpty(), "stored: " + database.rows);

                    stores.forEach(s -> s.capacity(Integer.MAX_VALUE));
                    orders.putAll(batch);
                    sim.runFor(DRAINED);
                    for (SimNode node : List.of(a, b)) {
                        LegioMap<String, Integer> seen = node.map(MAP);
                        batch.forEach((key, value) -> assertEquals(value, seen.get(key)));
                    }
                    assertEquals(batch, database.rows);
                    assertEquals(20, events.size());
                });
    }

    @Test
    void aWriteTheMapHasNoRoomForLeavesTheQueueAsItWas() {
        List<CappedStore> stores = new CopyOnWriteArrayList<>();
        RecordingStore<String, Integer> database = new RecordingStore<>();
        Seeds.check(
                setup -> {
                    stores.clear();
                    database.rows.clear();
                    database.history.clear();
                    return capped(setup, behind(database).build(), stores, Integer.MAX_VALUE, MAP);
                },
                sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    sim.awaitMembers(2, a, b);
                    LegioMap<String, Integer> orders = a.map(MAP);
                    for (int i = 0; i < 20; i++) orders.set("o" + i, 1);
                    sim.runFor(DRAINED);
                    assertEquals(20, database.rows.size());

                    for (int i = 0; i < 20; i++) orders.delete("o" + i); // queued
                    stores.forEach(s -> s.capacity(0));
                    for (int i = 0; i < 20; i++) {
                        String known = "o" + i;
                        String fresh = "n" + i;
                        assertRefused(() -> orders.set(known, 2));
                        assertRefused(() -> orders.set(fresh, 2));
                        assertNull(orders.get(known));
                        assertNull(orders.get(fresh));
                    }
                    assertEquals(20, orders.stats().pendingStoreWrites(), "the deletions alone");
                    sim.runFor(DRAINED);
                    assertEquals(
                            Map.of(), database.rows, "the deletions reached the store, the refused writes did not");
                    for (int i = 0; i < 20; i++) {
                        assertFalse(database.history.containsKey("n" + i));
                        assertFalse(database.history("o" + i).contains(2));
                    }
                    assertEquals(0, orders.stats().pendingStoreWrites());
                });
    }

    /**
     * The disk of the primary fails for good at each step of one write in turn. The write changes an entry, or adds one
     * to a map at its maximum size, which evicts another; the primary itself asks for it, or another member.
     */
    @Test
    void aDiskThatFailsInTheMiddleOfAWriteNeverSplitsTheMapFromItsStore() {
        List<String> wrong = new ArrayList<>();
        Map<String, Integer> outcomes = new TreeMap<>();
        for (PersistenceSync sync : List.of(PersistenceSync.ALWAYS, PersistenceSync.NONE)) {
            for (boolean adds : List.of(false, true)) {
                for (boolean remote : List.of(false, true)) {
                    for (int step = 0; step <= 8; step++) {
                        outcomes.merge(failAt(step, sync, adds, remote, wrong), 1, Integer::sum);
                    }
                }
            }
        }
        assertEquals(List.of(), wrong, wrong.size() + " wrong, of " + outcomes);
        assertEquals(Set.of("kept", "refused", "unknown"), outcomes.keySet(), "the steps miss an outcome");
    }

    private static String failAt(int step, PersistenceSync sync, boolean adds, boolean remote, List<String> wrong) {
        RecordingStore<String, Integer> database = new RecordingStore<>();
        MapConfig map = behind(database).persistent(true).maxSize(1).build();
        String run = sync + (adds ? ", new entry" : ", known entry") + (remote ? ", remote" : ", local")
                + ", disk failing at change " + step + ": ";
        try (var sim = Simulation.builder(1 + step)
                .nodes(c ->
                        c.partitionCount(1).backupCount(0).persistenceSync(sync).map(MAP, map))
                .build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            boolean first = a.map(MAP).ownerOf("k").orElseThrow().equals(a.member());
            SimNode primary = first ? a : b;
            SimNode other = first ? b : a;
            LegioMap<String, Integer> orders = (remote ? other : primary).map(MAP);
            orders.set(adds ? "other" : "k", 1);
            sim.runFor(DRAINED);

            sim.disk(primary.host()).failAfter(step);
            String outcome;
            try {
                orders.set("k", 2);
                outcome = "kept";
            } catch (UnknownOutcomeException e) {
                outcome = "unknown";
            } catch (LegioException e) {
                outcome = "refused";
            }
            sim.runFor(DRAINED);
            // a listing reads the memory only: a get would load the value from the store
            boolean inMemory = orders.values().stream().anyMatch(v -> v == 2);
            boolean stored = Objects.equals(database.row("k"), 2);
            if (inMemory && !stored) wrong.add(run + outcome + ", in the map, never stored");
            if (outcome.equals("refused") && (inMemory || stored))
                wrong.add(run + "refused, yet" + (inMemory ? " in the map" : "") + (stored ? " stored" : ""));
            if (outcome.equals("kept") && !(inMemory && stored))
                wrong.add(run + "confirmed, yet" + (inMemory ? "" : " not in the map") + (stored ? "" : " not stored"));
            return outcome;
        }
    }

    private static void assertRefused(org.junit.jupiter.api.function.Executable write) {
        LegioException refused = assertThrows(LegioException.class, write);
        assertFalse(refused instanceof UnknownOutcomeException, refused.toString());
        assertTrue(refused.getMessage().contains("store full"), refused.getMessage());
    }
}
