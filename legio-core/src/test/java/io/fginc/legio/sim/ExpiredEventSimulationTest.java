package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.sim.SimulatedEntryListenerTest.Recorder;
import io.fginc.legio.spi.PartitionStore;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** The end of an entry's time to live gives one EXPIRED event, whatever the copies do meanwhile. */
class ExpiredEventSimulationTest {

    private static final int ENTRIES = 600;

    /** Type of the message that tells the backups which entries went. */
    private static final short DISCARD = 55;

    /** How many EXPIRED events each key had. */
    private static Map<Integer, Long> expirations(Recorder<Integer, Integer> recorder) {
        return recorder.events().stream()
                .filter(e -> e.type() == EntryEvent.Type.EXPIRED)
                .collect(Collectors.groupingBy(EntryEvent::key, Collectors.counting()));
    }

    private static void write(Simulation sim, LegioMap<Integer, Integer> map, int from, int to) {
        for (int i = from; i < to; i++) {
            map.put(i, i, Duration.ofMillis(200));
            if (i % 50 == 0) sim.runFor(Duration.ofSeconds(1));
        }
    }

    private static void assertOnceEach(Recorder<Integer, Integer> recorder, int entries) {
        Map<Integer, Long> expired = expirations(recorder);
        assertEquals(List.of(), recorder.lost());
        assertEquals(entries, expired.size(), "keys whose expiration was told");
        assertTrue(expired.values().stream().allMatch(n -> n == 1), "each once: " + expired);
    }

    /** Two members whose purges do not run at the same moment, and a listener on the first. */
    private record Pair(SimNode a, SimNode b, Recorder<Integer, Integer> recorder) {
        static Pair start(Simulation sim) {
            SimNode a = sim.start();
            sim.runFor(Duration.ofMillis(new Random(sim.seed()).nextInt(1000)));
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            Recorder<Integer, Integer> recorder = new Recorder<>();
            a.<Integer, Integer>map("m").addEntryListener(recorder, true);
            return new Pair(a, b, recorder);
        }
    }

    @Test
    void theRepairOfTheCopiesTakesNoEventAway() {
        Seeds.check(b -> b.nodes(c -> c.antiEntropyInterval(Duration.ofSeconds(2))), sim -> {
            Pair pair = Pair.start(sim);
            write(sim, pair.b().map("m"), 0, ENTRIES);
            sim.runFor(Duration.ofSeconds(60));
            assertOnceEach(pair.recorder(), ENTRIES);
        });
    }

    /** A copy whose clock is ahead sees the entries end before their primary does. */
    @Test
    void aClockAheadTakesNoEventAway() {
        Seeds.check(
                b -> b.clockSkew(Duration.ofSeconds(10)).nodes(c -> c.antiEntropyInterval(Duration.ofSeconds(2))),
                sim -> {
                    Pair pair = Pair.start(sim);
                    write(sim, pair.b().map("m"), 0, ENTRIES);
                    sim.runFor(Duration.ofSeconds(120));
                    assertOnceEach(pair.recorder(), ENTRIES);
                });
    }

    /** Reads that ask several copies, while the entries end. */
    @Test
    void quorumReadsTakeNoEventAway() {
        Seeds.check(b -> b.nodes(c -> c), sim -> {
            Pair pair = Pair.start(sim);
            LegioMap<Integer, Integer> map = pair.b().<Integer, Integer>map("m").withConsistency(Consistency.QUORUM);
            for (int i = 0; i < 300; i++) map.put(i, i, Duration.ofMillis(500));
            for (int round = 0; round < 10; round++) {
                for (int i = 0; i < 300; i++) map.get(i);
                sim.runFor(Duration.ofMillis(100));
            }
            sim.runFor(Duration.ofSeconds(60));
            assertOnceEach(pair.recorder(), 300);
        });
    }

    /**
     * The primary keeps no trace of the entries, older than {@code tombstoneTtl}, and the backup is never
     * told: what it still holds does not come back, and goes in the end.
     */
    @Test
    void aBackupThatWasNotToldBringsNoSecondEvent() {
        List<PartitionStore> stores = new CopyOnWriteArrayList<>();
        Seeds.check(
                b -> b.nodes(c -> c.antiEntropyInterval(Duration.ofSeconds(2))
                        .tombstoneTtl(Duration.ofSeconds(1))
                        .partitionStore(n -> {
                            PartitionStore store = new InMemoryPartitionStore(n);
                            stores.add(store);
                            return store;
                        })),
                sim -> {
                    stores.clear();
                    Pair pair = Pair.start(sim);
                    sim.network()
                            .dropRequests(
                                    (from, bytes) -> ByteBuffer.wrap(bytes).getShort() == DISCARD);
                    LegioMap<Integer, Integer> map = pair.b().map("m");
                    for (int i = 0; i < 300; i++) map.put(i, i, Duration.ofSeconds(3));
                    sim.runFor(Duration.ofSeconds(30));
                    assertOnceEach(pair.recorder(), 300);
                    sim.runFor(Duration.ofSeconds(60));
                    assertOnceEach(pair.recorder(), 300);
                    for (PartitionStore store : stores) {
                        for (int p = 0; p < 271; p++) assertEquals(0, store.liveCount(p, "m"));
                    }
                });
    }

    @Test
    void membersThatJoinAndLeaveTakeNoEventAway() {
        Seeds.check(b -> b.nodes(c -> c), sim -> {
            Pair pair = Pair.start(sim);
            LegioMap<Integer, Integer> map = pair.a().map("m");
            for (int round = 0; round < 3; round++) {
                for (int i = 0; i < 300; i++) map.put(round * 300 + i, i, Duration.ofMillis(200 + 5 * i));
                SimNode c = sim.start();
                sim.awaitMembers(3, pair.a(), pair.b(), c);
                SimulatedClusterTest.awaitRedundancy(sim, pair.a(), Redundancy.SAFE);
                for (int i = 0; i < 300; i++) map.put(10_000 + round * 300 + i, i, Duration.ofMillis(200 + 5 * i));
                c.shutdown();
                sim.awaitMembers(2, pair.a(), pair.b());
                SimulatedClusterTest.awaitRedundancy(sim, pair.a(), Redundancy.SAFE);
            }
            sim.runFor(Duration.ofSeconds(90));
            assertOnceEach(pair.recorder(), 1800);
        });
    }

    /** What the crashed primary had not told, the next one tells. */
    @Test
    void theCrashOfAPrimaryTakesNoEventAway() {
        Seeds.check(b -> b.nodes(c -> c), sim -> {
            Pair pair = Pair.start(sim);
            LegioMap<Integer, Integer> map = pair.a().map("m");
            Random random = new Random(sim.seed());
            for (int i = 0; i < 300; i++) map.put(i, i, Duration.ofMillis(200 + random.nextInt(1500)));
            sim.runFor(Duration.ofMillis(200 + random.nextInt(1500)));
            pair.b().crash();
            sim.awaitMembers(1, pair.a());
            sim.runFor(Duration.ofSeconds(90));
            Map<Integer, Long> expired = expirations(pair.recorder());
            for (int i = 0; i < 300; i++) {
                int key = i;
                boolean lost = pair.recorder().lost().stream().anyMatch(l -> l.partition() == map.partitionOf(key));
                assertTrue(lost || expired.containsKey(key), "the expiration of " + key + " was not told");
            }
        });
    }
}
