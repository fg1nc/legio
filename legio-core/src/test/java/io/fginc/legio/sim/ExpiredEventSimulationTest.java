package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.sim.SimulatedEntryListenerTest.Recorder;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** The end of an entry's time to live gives one EXPIRED event, whatever the copies do meanwhile. */
class ExpiredEventSimulationTest {

    private static final int ENTRIES = 1500;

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
