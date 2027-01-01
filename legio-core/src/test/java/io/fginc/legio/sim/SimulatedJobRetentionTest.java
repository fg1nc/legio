package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterJobs;
import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.TaskContext;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.compute.ComputeAccess;
import io.fginc.legio.compute.api.ComputeOptions;
import io.fginc.legio.compute.protocol.BatchRange;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/** When finished jobs leave the registry by themselves. */
class SimulatedJobRetentionTest {
    private static final Duration LIMIT = Duration.ofMinutes(2);
    private static final Duration KEPT = Duration.ofMinutes(20);
    /** The time between two full passes, and a margin. */
    private static final Duration PASS = Duration.ofSeconds(35);

    /** The simulated nodes by uuid, for the tasks that wait. */
    private static final Map<String, SimNode> NODES = new ConcurrentHashMap<>();

    /** A step that keeps its decisions on disk, as those of durable batches. */
    private record Durable() implements ClusterJobs.Step, BatchRange {
        @Override
        public Object apply(TaskContext context, Object previous) {
            return "done";
        }

        @Override
        public long start() {
            return 0;
        }

        @Override
        public long end() {
            return 1;
        }

        @Override
        public String store() {
            return "decisions";
        }
    }

    @Test
    void finishedJobsLeaveOnceTheirRetentionIsOverWhateverHappensToTheMembers() {
        Seeds.check(setup -> setup.nodes(c -> retaining(c, KEPT).backupCount(2)), sim -> {
            Random random = new Random(sim.seed());
            List<SimNode> nodes = start(sim, 4);
            String[] all = nodes.stream().map(n -> n.member().uuid()).toArray(String[]::new);
            ClusterJobs jobs = nodes.getFirst().jobs();

            long submitted = now(nodes);
            List<String> over = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                assertTrue(jobs.submit("done-" + i, ctx -> "done"));
                over.add("done-" + i);
            }
            jobs.submit("failed", ctx -> {
                throw new IllegalStateException("no");
            });
            jobs.schedule("cancelled", Schedule.after(Duration.ofHours(5)), ctx -> "never");
            assertTrue(jobs.cancel("cancelled"));
            jobs.submitDetached(
                    "detached", JobDefinition.of(ctx -> "done").readableBy(all).retainResultFor(Duration.ofMinutes(1)));
            over.addAll(List.of("failed", "cancelled", "detached"));

            List<String> staying = List.of("running", "later", "cron", "stopped", "service", "read", "durable");
            jobs.submit("running", ctx -> {
                NODES.get(ctx.member().uuid()).sleep(Duration.ofMinutes(50));
                return "long";
            });
            jobs.schedule("later", Schedule.after(Duration.ofHours(5)), ctx -> "later");
            jobs.schedule("cron", Schedule.fixedRate(Duration.ofMinutes(1)), ctx -> "tick");
            jobs.schedule("stopped", Schedule.fixedRate(Duration.ofMinutes(1)), ctx -> "tick");
            assertTrue(jobs.cancel("stopped"));
            jobs.service("service", ctx -> {
                while (true) NODES.get(ctx.member().uuid()).sleep(Duration.ofMinutes(1));
            });
            jobs.submitDetached(
                    "read", JobDefinition.of(ctx -> "read").readableBy(all).retainResultFor(Duration.ofHours(2)));
            jobs.submitDetached(
                    "durable",
                    JobDefinition.of(ctx -> 0, new Durable()).readableBy(all).retainResultFor(Duration.ofMinutes(1)));
            awaitOver(sim, nodes, over);
            awaitOver(sim, nodes, List.of("read", "durable"));
            long ended = now(nodes);

            for (int round = 0; round < 3; round++) shake(sim, random, nodes);
            runUntil(sim, nodes, submitted + KEPT.toMillis() - 1000);
            for (String id : over) assertNotNull(status(nodes, id), id + " left too early");
            assertEquals("done", nodes.getFirst().jobs().result("done-0"));

            runUntil(sim, nodes, ended + KEPT.plus(PASS).toMillis());
            for (String id : over) assertNull(status(nodes, id), id + " is still there");
            for (String id : staying) assertNotNull(status(nodes, id), id + " left");
            assertEquals("read", nodes.getFirst().jobs().result("read"));
            assertEquals(State.RUNNING, status(nodes, "running").state());

            // The name is free again, and a job counts from its own end, whenever it began.
            assertTrue(nodes.getFirst().jobs().submit("done-0", ctx -> "again"));
            awaitOver(sim, nodes, List.of("done-0"));
            assertEquals("again", nodes.getFirst().jobs().result("done-0"));
            sim.await("the long job", () -> status(nodes, "running").state() == State.SUCCEEDED, Duration.ofHours(2));
            long last = now(nodes);
            assertNull(status(nodes, "done-0"));
            shake(sim, random, nodes);
            runUntil(sim, nodes, last + KEPT.toMillis() - 1000);
            assertEquals("long", nodes.getFirst().jobs().result("running"));
            runUntil(sim, nodes, last + KEPT.plus(PASS).toMillis());
            assertNull(status(nodes, "running"));
            assertNotNull(status(nodes, "durable"));
        });
    }

    @Test
    void finishedJobsStayWithoutTheSetting() {
        Seeds.runOne(1, builder -> builder, sim -> {
            List<SimNode> nodes = start(sim, 3);
            List<String> ids = IntStream.range(0, 20).mapToObj(i -> "done-" + i).toList();
            for (String id : ids) nodes.getFirst().jobs().submit(id, ctx -> "done");
            awaitOver(sim, nodes, ids);
            sim.runFor(Duration.ofMinutes(50));
            for (String id : ids) assertEquals("done", nodes.getFirst().jobs().result(id));
        });
    }

    /** The jobs a member without the setting kept are all due when it leaves. */
    @Test
    void removingManyJobsDoesNotHoldBackTheWorkToPlace() {
        int finished = 600;
        Seeds.runOne(
                1,
                setup -> setup.node("without", c -> c).node("with", c -> retaining(c, Duration.ofMinutes(1))),
                sim -> {
                    SimNode without = sim.start("without");
                    SimNode with = sim.start("with");
                    sim.awaitMembers(2, without, with);
                    SimulatedClusterTest.awaitRedundancy(sim, with, Redundancy.SAFE);
                    List<String> ids = IntStream.range(0, finished)
                            .mapToObj(i -> "done-" + i)
                            .toList();
                    for (String id : ids) assertTrue(with.jobs().submit(id, ctx -> "done"));
                    List<ClusterJobs.ExecutionEvent> events = new CopyOnWriteArrayList<>();
                    awaitOver(sim, List.of(with), ids);
                    with.jobs().onExecution((uuid, event) -> events.add(event));
                    sim.runFor(Duration.ofMinutes(3));

                    // Each member applied its own value to the jobs it is the primary of.
                    int left = with.jobs().registrations().size();
                    assertTrue(left > 200 && left < 400, left + " jobs left");
                    assertEquals(List.of(left, left), ComputeAccess.size(without.jobs()));
                    assertEquals(List.of(0, 0), ComputeAccess.size(with.jobs()));
                    without.shutdown();
                    sim.awaitMembers(1, with);
                    assertTrue(with.jobs().submit("new", ctx -> "new"));
                    int before = with.jobs().registrations().size();
                    int most = 0;
                    boolean placed = false;
                    while (before > 1) {
                        sim.runFor(Duration.ofMillis(200));
                        int after = with.jobs().registrations().size();
                        most = Math.max(most, before - after);
                        placed |= with.jobs().status("new").state() == State.SUCCEEDED;
                        assertTrue(after < before || after > left / 2, after + " jobs wait for the next pass");
                        before = after;
                    }
                    assertTrue(placed, "the new job waited for the removals");
                    assertTrue(most <= 100, most + " jobs removed at once");
                    assertEquals(
                            List.of(ClusterJobs.ExecutionEvent.SUBMITTED, ClusterJobs.ExecutionEvent.SUCCEEDED),
                            events);
                });
    }

    private static LegioConfig.Builder retaining(LegioConfig.Builder config, Duration retention) {
        return config.option(ComputeOptions.JOB_RETENTION, retention);
    }

    /** Stops a member brutally or not, or cuts it off, then waits for the copies to be back. */
    private static void shake(Simulation sim, Random random, List<SimNode> nodes) {
        sim.runFor(Duration.ofMillis(random.nextInt(15_000)));
        SimNode node = nodes.get(random.nextInt(nodes.size()));
        int event = random.nextInt(3);
        if (event == 2) {
            List<SimNode> others = new ArrayList<>(nodes);
            others.remove(node);
            sim.partition(List.of(node), others);
            sim.runFor(Duration.ofSeconds(20));
            sim.heal();
        } else {
            if (event == 0) node.crash();
            else node.shutdown();
            nodes.remove(node);
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            nodes.add(register(sim.start(node.host())));
        }
        sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
    }

    private static List<SimNode> start(Simulation sim, int count) {
        List<SimNode> nodes = new ArrayList<>(
                Stream.generate(() -> register(sim.start())).limit(count).toList());
        sim.awaitMembers(count, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        return nodes;
    }

    private static SimNode register(SimNode node) {
        NODES.put(node.member().uuid(), node);
        return node;
    }

    private static void awaitOver(Simulation sim, List<SimNode> nodes, List<String> ids) {
        List<String> left = new ArrayList<>(ids);
        sim.await(
                "every job over",
                () -> {
                    left.removeIf(id -> status(nodes, id).state().terminal());
                    return left.isEmpty();
                },
                LIMIT);
    }

    private static ClusterJobs.Status status(List<SimNode> nodes, String id) {
        return nodes.getFirst().jobs().status(id);
    }

    private static void runUntil(Simulation sim, List<SimNode> nodes, long millis) {
        long left = millis - now(nodes);
        assertTrue(left > 0, "the members took too long to settle");
        sim.runFor(Duration.ofMillis(left));
    }

    private static long now(List<SimNode> nodes) {
        return nodes.getFirst().node().clock().millis();
    }
}
