package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.compute.ComputeAccess;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/** How the members find the registered work to place, without reading the registry at every scan. */
class SimulatedJobRegistryTest {
    private static final Duration LIMIT = Duration.ofMinutes(5);
    private static final Duration PASS = Duration.ofSeconds(30);

    @Test
    void finishedJobsCostOnlyTheFullPasses() {
        int finished = 200;
        Seeds.runOne(1, builder -> builder, sim -> {
            List<SimNode> nodes = start(sim, 3);
            List<String> ids = names("done", finished);
            for (String id : ids) assertTrue(nodes.getFirst().jobs().submit(id, ctx -> "done"));
            awaitDone(sim, nodes.getFirst(), ids, LIMIT);
            sim.runFor(PASS);
            long before = entriesRead(nodes);
            Duration time = Duration.ofMinutes(10);
            sim.runFor(time);
            long read = entriesRead(nodes) - before;
            long passes = time.dividedBy(PASS) + 1;
            // A full pass lists then reads each entry once, on its primary.
            assertTrue(read <= 2 * finished * passes, read + " entries listed or read in " + passes + " passes");
        });
    }

    /** With the full pass off, the listener alone has to tell each member what it must place. */
    @Test
    void delayedJobsRunOnTimeWhoeverBecomesTheirPrimary() {
        Seeds.check(setup -> setup.nodes(c -> c.backupCount(2)), sim -> {
            Random random = new Random(sim.seed());
            List<SimNode> nodes = start(sim, 4);
            nodes.forEach(node -> ComputeAccess.stopRefreshing(node.jobs()));
            List<String> ids = names("delayed", 60);
            for (int i = 0; i < ids.size(); i++)
                assertTrue(nodes.get(i % 4)
                        .jobs()
                        .schedule(ids.get(i), Schedule.after(Duration.ofSeconds(1 + i * 3L)), ctx -> "done"));
            long start = now(nodes.getFirst());
            for (int round = 0; round < 4; round++) {
                sim.runFor(Duration.ofMillis(random.nextInt(15_000)));
                SimNode node = nodes.get(random.nextInt(nodes.size()));
                switch (random.nextInt(3)) {
                    case 0 -> node.crash();
                    case 1 -> node.shutdown();
                    default -> {
                        List<SimNode> others = new ArrayList<>(nodes);
                        others.remove(node);
                        sim.partition(List.of(node), others);
                        sim.runFor(Duration.ofSeconds(20));
                        sim.heal();
                        sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
                        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
                        continue;
                    }
                }
                nodes.remove(node);
                sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
                SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
                SimNode back = sim.start(node.host());
                nodes.add(back);
                sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
                ComputeAccess.stopRefreshing(back.jobs());
                SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            }
            long last = start + Duration.ofSeconds(1 + ids.size() * 3L).toMillis();
            long left = Math.max(0, last - now(nodes.getFirst()));
            awaitDone(sim, nodes.getFirst(), ids, Duration.ofMillis(left).plusSeconds(15));
            for (String id : ids) assertEquals("done", nodes.getFirst().jobs().result(id));
        });
    }

    @Test
    void theFullPassFindsAChangeTheListenerMissed() {
        Seeds.check(sim -> {
            List<SimNode> nodes = start(sim, 3);
            nodes.forEach(node -> ComputeAccess.stopListening(node.jobs()));
            List<String> ids = names("missed", 20);
            for (String id : ids) assertTrue(nodes.getFirst().jobs().submit(id, ctx -> "done"));
            awaitDone(sim, nodes.getFirst(), ids, PASS.plusSeconds(15));
        });
    }

    private static List<SimNode> start(Simulation sim, int count) {
        List<SimNode> nodes =
                new ArrayList<>(Stream.generate(sim::start).limit(count).toList());
        sim.awaitMembers(count, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        return nodes;
    }

    private static List<String> names(String prefix, int count) {
        return IntStream.range(0, count).mapToObj(i -> prefix + "-" + i).toList();
    }

    private static void awaitDone(Simulation sim, SimNode node, List<String> ids, Duration within) {
        List<String> left = new ArrayList<>(ids);
        sim.await(
                "every job done",
                () -> {
                    left.removeIf(id -> node.jobs().status(id).state() == State.SUCCEEDED);
                    return left.isEmpty();
                },
                within);
    }

    private static long now(SimNode node) {
        return node.node().clock().millis();
    }

    private static long entriesRead(List<SimNode> nodes) {
        return nodes.stream()
                .mapToLong(node -> ComputeAccess.entriesRead(node.jobs()))
                .sum();
    }
}
