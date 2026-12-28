package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.EntryListener;
import io.fginc.legio.EventsLost;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * No event is lost silently: a change that does not reach a listener is reported by
 * {@code onLost} for its partition, whether the subscriber's queue on the primary overflowed, the
 * primary crashed before sending it, or the listener itself fell too far behind.
 */
class MapEventLossSimulationTest {

    /**
     * A short network cut while the primary queues more than 10,000 events: the oldest are dropped,
     * among them the last change of a partition that stays quiet afterwards.
     */
    @Test
    void anEventDroppedFromAFullQueueIsReportedLost() {
        for (long seed = 1; seed <= 3; seed++) {
            Seeds.runOne(
                    seed,
                    b -> b.nodes(c -> c.backupCount(0).partitionCount(8)).node("node-2", c -> c.liteMember(true)),
                    sim -> {
                        SimNode data = sim.start();
                        SimNode lite = sim.start();
                        sim.awaitMembers(2, data, lite);
                        LegioMap<Integer, String> map = data.map("m");
                        var recorder = new SimulatedEntryListenerTest.Recorder<Integer, String>();
                        lite.<Integer, String>map("m").addEntryListener(recorder, true);

                        int watched = 0;
                        int partition = map.partitionOf(watched);
                        List<Integer> fillers = new ArrayList<>();
                        for (int k = 1; fillers.size() < 20; k++) {
                            if (map.partitionOf(k) != partition) {
                                fillers.add(k);
                            }
                        }
                        map.put(watched, "v1");
                        sim.await("first event", () -> recorder.size() == 1, Duration.ofSeconds(5));

                        sim.partition(List.of(lite), List.of(data)); // well under SWIM's detection
                        map.put(watched, "final");
                        for (int i = 0; i < 10_500; i++) {
                            map.put(fillers.get(i % fillers.size()), "f" + i);
                        }
                        sim.runFor(Duration.ofMillis(500));
                        sim.heal();
                        sim.runFor(Duration.ofSeconds(30));
                        assertEquals(2, lite.members().size(), "the subscriber never left the cluster");

                        boolean delivered = recorder.events().stream()
                                .anyMatch(e -> e.key() == watched && "final".equals(e.newValue()));
                        boolean reported = recorder.lost().stream().anyMatch(l -> l.partition() == partition);
                        assertTrue(
                                delivered || reported,
                                "the last change of key " + watched + " (partition " + partition + ") was neither"
                                        + " delivered nor reported lost; losses: " + recorder.lost());
                    });
        }
    }

    /**
     * A network cut while the primary queues 300 changes of 160 KiB: about 94 MiB of keys and
     * values, far under the count limit. The queue keeps at most its byte limit; the rest is
     * reported lost, not kept in memory.
     */
    @Test
    void aQueueOfLargeValuesIsBoundedInBytes() {
        Seeds.runOne(
                5,
                b -> b.nodes(c -> c.backupCount(0).partitionCount(4)).node("node-2", c -> c.liteMember(true)),
                sim -> {
                    SimNode data = sim.start();
                    SimNode lite = sim.start();
                    sim.awaitMembers(2, data, lite);
                    LegioMap<Integer, String> map = data.map("m");
                    Counter counter = new Counter();
                    lite.<Integer, String>map("m").addEntryListener(counter, true);
                    map.put(0, "v");
                    sim.await("first event", () -> counter.events() == 1, Duration.ofSeconds(5));

                    sim.partition(List.of(lite), List.of(data)); // well under SWIM's detection
                    String large = "x".repeat(160 << 10);
                    int writes = 300;
                    for (int i = 0; i < writes; i++) {
                        map.set(0, large);
                    }
                    sim.runFor(Duration.ofMillis(500));
                    sim.heal();
                    sim.runFor(Duration.ofSeconds(30));
                    assertEquals(2, lite.members().size(), "the subscriber never left the cluster");

                    long delivered = counter.events() - 1;
                    assertTrue(
                            delivered * 2 * (160 << 10) <= 70L << 20,
                            delivered + " of " + writes + " changes of 160 KiB were kept for the subscriber");
                    assertFalse(counter.lost().isEmpty(), "the dropped changes are reported lost");
                });
    }

    /**
     * A local listener slower than the writes: what it would hold past the byte limit is counted
     * lost, even far under the count limit.
     */
    @Test
    void aSlowLocalListenerIsBoundedInBytes() {
        Seeds.runOne(9, b -> b.nodes(c -> c.backupCount(0).partitionCount(4)), sim -> {
            SimNode data = sim.start();
            sim.awaitMembers(1, data);
            LegioMap<Integer, String> map = data.map("m");
            Counter counter = new Counter(sim.scheduler().group("slow"));
            map.addLocalEntryListener(counter, true);
            String large = "x".repeat(160 << 10);
            int writes = 600;
            for (int i = 0; i < writes; i++) {
                map.set(i % 4, large);
            }
            sim.runFor(Duration.ofSeconds(30));
            assertTrue(counter.events() < writes, counter.events() + " of " + writes + " changes were kept");
            assertFalse(counter.lost().isEmpty(), "the changes it could not keep are reported lost");
        });
    }

    /** Counts events without keeping their values; optionally a millisecond of simulated time each. */
    private static final class Counter implements EntryListener<Integer, String> {
        final SimScheduler.Group waits;
        final List<EventsLost> lost = new ArrayList<>();
        int events;

        Counter() {
            this(null);
        }

        Counter(SimScheduler.Group waits) {
            this.waits = waits;
        }

        @Override
        public void onEvent(EntryEvent<Integer, String> event) {
            if (waits != null) {
                waits.sleep(Duration.ofMillis(10));
            }
            synchronized (this) {
                events++;
            }
        }

        @Override
        public synchronized void onLost(EventsLost loss) {
            lost.add(loss);
        }

        synchronized int events() {
            return events;
        }

        synchronized List<EventsLost> lost() {
            return List.copyOf(lost);
        }
    }

    /**
     * The primary replicates a write it cannot announce to the subscriber, then crashes; nothing
     * else is written to the partition. The new primary's claim tells the subscriber.
     */
    @Test
    void theLastEventOfACrashedPrimaryIsDeliveredOrReportedLost() {
        for (long seed = 1; seed <= 5; seed++) {
            Seeds.runOne(
                    seed,
                    b -> b.nodes(c -> c.backupCount(1).partitionCount(1)).node("node-3", c -> c.liteMember(true)),
                    sim -> {
                        SimNode a = sim.start();
                        SimNode b = sim.start();
                        SimNode lite = sim.start();
                        sim.awaitMembers(3, a, b, lite);
                        SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                        SimNode primary = a.node().partitions().isPrimary(0) ? a : b;
                        SimNode backup = primary == a ? b : a;
                        LegioMap<String, String> map = primary.map("m");
                        var recorder = new SimulatedEntryListenerTest.Recorder<String, String>();
                        lite.<String, String>map("m").addEntryListener(recorder, true);
                        map.put("k", "v1");
                        sim.await("first event", () -> recorder.size() == 1, Duration.ofSeconds(5));

                        sim.partition(List.of(lite), List.of(primary));
                        map.put("k", "final"); // applied, replicated to the backup, acknowledged
                        primary.crash();
                        sim.heal();
                        sim.awaitMembers(2, backup, lite);
                        sim.runFor(Duration.ofSeconds(60));
                        assertEquals("final", lite.<String, String>map("m").get("k"), "the write survived");

                        boolean delivered = recorder.events().stream().anyMatch(e -> "final".equals(e.newValue()));
                        assertTrue(
                                delivered || !recorder.lost().isEmpty(),
                                "k=final neither delivered nor reported lost 60 s after the failover; events: "
                                        + recorder.events());
                    });
        }
    }

    /** A listener that takes a millisecond of (simulated) time per event. */
    private static final class Slow implements EntryListener<Integer, Integer> {
        final SimScheduler.Group waits;
        final Map<Integer, Integer> last = new HashMap<>();
        final List<EventsLost> lost = new ArrayList<>();
        int events;

        Slow(SimScheduler.Group waits) {
            this.waits = waits;
        }

        @Override
        public void onEvent(EntryEvent<Integer, Integer> event) {
            waits.sleep(Duration.ofMillis(1));
            synchronized (this) {
                events++;
                last.put(event.key(), event.newValue());
            }
        }

        @Override
        public synchronized void onLost(EventsLost loss) {
            lost.add(loss);
        }
    }

    /**
     * A listener three times slower than the writes, which the network carries without delay: what
     * it cannot keep up with is reported lost instead of piling up in memory, and the last change of
     * each key is delivered or reported.
     */
    @Test
    void aSlowListenerIsToldWhatItCouldNotKeepUpWith() {
        for (boolean local : new boolean[] {false, true}) {
            Seeds.runOne(
                    7,
                    b -> b.nodes(c -> c.backupCount(0).partitionCount(4)).node("node-2", c -> c.liteMember(true)),
                    sim -> {
                        SimNode data = sim.start();
                        SimNode lite = sim.start();
                        sim.awaitMembers(2, data, lite);
                        LegioMap<Integer, Integer> map = data.map("m");
                        Slow slow = new Slow(sim.scheduler().group("slow"));
                        if (local) {
                            map.addLocalEntryListener(slow, true);
                        } else {
                            lite.<Integer, Integer>map("m").addEntryListener(slow, true);
                        }
                        sim.runFor(Duration.ofSeconds(2));
                        int writes = 30_000;
                        for (int i = 0; i < writes; i++) {
                            map.set(i % 40, i);
                            if (i % 100 == 99) {
                                sim.runFor(Duration.ofMillis(33)); // 3,000 writes a second, the listener takes 1,000
                            }
                        }
                        sim.runFor(Duration.ofSeconds(60));
                        synchronized (slow) {
                            assertFalse(
                                    slow.lost.isEmpty(),
                                    (local ? "local" : "remote") + " listener got " + slow.events
                                            + " events, no loss: it"
                                            + " must be told it lost some rather than have them all kept in memory");
                            assertTrue(slow.events < writes, "not everything was kept for the listener");
                            for (int k = 0; k < 40; k++) {
                                int key = k;
                                boolean reported =
                                        slow.lost.stream().anyMatch(l -> l.partition() == map.partitionOf(key));
                                assertTrue(
                                        reported
                                                || Integer.valueOf(writes - 40 + k)
                                                        .equals(slow.last.get(k)),
                                        "the last change of key " + k + " was neither delivered nor reported lost");
                            }
                        }
                    });
        }
    }
}
