package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.NearCacheConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/** A near cache without time to live gives what the map holds after any mix of map operations by another member. */
class NearCacheOperationsSimulationTest {

    private static final Duration SOON = Duration.ofSeconds(60);

    private static final UnaryOperator<LegioConfig.Builder> NEAR = b -> b.map(
            "m",
            MapConfig.builder()
                    .nearCache(
                            NearCacheConfig.builder().timeToLive(Duration.ZERO).build())
                    .build());

    private static List<String> mismatches(List<SimNode> nodes) {
        List<String> found = new ArrayList<>();
        for (SimNode node : nodes) {
            LegioMap<String, Integer> map = node.map("m");
            for (int i = 0; i < 120; i++) {
                String key = "k-" + i;
                Integer expected;
                Integer cached;
                try {
                    expected = map.withConsistency(Consistency.QUORUM).get(key);
                    cached = map.get(key);
                } catch (LegioException | IllegalStateException e) {
                    found.add(node + " " + key + ": " + e.getMessage());
                    continue;
                }
                if (expected == null ? cached != null : !expected.equals(cached)) {
                    found.add(node + " " + key + ": " + cached + " instead of " + expected);
                }
            }
        }
        return found;
    }

    private static void mix(Simulation sim, boolean failures, boolean destroys) {
        Random random = new Random(sim.seed());
        List<SimNode> live = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start(), sim.start()));
        sim.awaitMembers(4, live.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, live.getFirst(), Redundancy.SAFE);
        SimNode reader = live.get(0);
        SimNode writer = live.get(1);
        AtomicBoolean stopped = new AtomicBoolean();
        AtomicInteger running = new AtomicInteger(2);
        AtomicInteger done = new AtomicInteger();
        reader.run("reader", () -> {
            Random r = new Random(sim.seed() * 31);
            LegioMap<String, Integer> map = reader.map("m");
            try {
                while (!stopped.get()) {
                    try {
                        map.get("k-" + r.nextInt(120));
                    } catch (LegioException | IllegalStateException refused) {
                        // a copy moving, or the map being destroyed
                    }
                    reader.sleep(Duration.ofMillis(r.nextInt(4)));
                }
            } finally {
                running.decrementAndGet();
            }
        });
        OperationMix.start(sim, writer, 1, Duration.ofSeconds(3), destroys, stopped, running, done);
        for (int round = 0; round < 4; round++) {
            sim.runFor(Duration.ofMillis(200 + random.nextInt(1_500)));
            if (failures) {
                SimNode other = live.get(2 + random.nextInt(live.size() - 2));
                switch (random.nextInt(3)) {
                    case 0 -> {
                        other.crash();
                        live.remove(other);
                        live.add(sim.start());
                    }
                    case 1 -> {
                        other.shutdown();
                        live.remove(other);
                        live.add(sim.start());
                    }
                    default -> live.add(sim.start());
                }
                sim.awaitMembers(live.size(), live.toArray(SimNode[]::new));
            }
        }
        // The last writes stay long enough to be read: no expiry for what follows.
        LegioMap<String, Integer> last = writer.map("m");
        stopped.set(true);
        sim.await("the tasks", () -> running.get() == 0, SOON);
        for (int i = 0; i < 120; i += 3) last.put("k-" + i, 5_000_000 + i);
        for (int i = 0; i < 120; i++) {
            try {
                reader.<String, Integer>map("m").get("k-" + i);
            } catch (LegioException | IllegalStateException moving) {
                // read again below
            }
        }
        for (int i = 1; i < 120; i += 6) last.evict("k-" + i);
        for (int i = 0; i < 120; i += 9) last.putTransient("k-" + i, 6_000_000 + i);
        last.removeAll(OperationMix.SEVENTH);
        SimulatedClusterTest.awaitRedundancy(sim, reader, Redundancy.SAFE);
        try {
            sim.await(
                    "near caches match the map",
                    () -> mismatches(List.of(reader, writer)).isEmpty(),
                    SOON);
        } catch (AssertionError e) {
            throw new AssertionError(
                    "seed " + sim.seed() + " outdated near cache entries: " + mismatches(List.of(reader, writer)), e);
        }
        assertTrue(reader.map("m").nearCacheStats().hits() > 0, "the near cache was not used");
        assertTrue(done.get() > 50, "the mix did little: " + done);
    }

    @Test
    void nearCachesFollowEveryOperation() {
        Seeds.check(b -> b.nodes(NEAR), sim -> mix(sim, false, false));
    }

    @Test
    void nearCachesFollowEveryOperationAndDestructions() {
        Seeds.check(b -> b.nodes(NEAR), sim -> mix(sim, false, true));
    }

    @Test
    void nearCachesFollowEveryOperationThroughFailures() {
        Seeds.check(b -> b.nodes(NEAR), sim -> mix(sim, true, true));
    }
}
