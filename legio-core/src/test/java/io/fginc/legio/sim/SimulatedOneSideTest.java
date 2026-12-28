package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.Redundancy;
import io.fginc.legio.internal.cluster.Majority.Side;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * During a network cut, one side at most goes on with a detached job; the others suspend it and take it
 * up again when the members meet. Over many seeds ({@link Seeds}).
 */
class SimulatedOneSideTest {
    private static final Duration LIMIT = Duration.ofMinutes(3);
    /** Longer than it takes to declare unreachable members dead and to agree on the next reference. */
    private static final Duration DETECTED = Duration.ofSeconds(20);

    private static final String JOB = "closing";

    /** What the code of the jobs did, by seed: that code runs in this JVM. */
    private static final Map<Long, Trace> TRACES = new ConcurrentHashMap<>();

    private static final class Trace {
        /** The member that ran each attempt, in order. */
        final List<String> runs = new CopyOnWriteArrayList<>();

        volatile Map<String, SimNode> nodes = Map.of();
        /** How long each attempt takes; those after the last take no time. */
        volatile List<Duration> stages = List.of();
        /** Attempts that end with an error. */
        volatile int failures;
    }

    // --- cuts ---------------------------------------------------------------------------------

    @Test
    void theIsolatedCoordinatorStopsAndTheOthersFinish() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 3, Duration.ofMinutes(1));
            SimNode old = holder(JOB, n);
            List<SimNode> others = without(n, old);
            submit(others.getFirst(), JOB);
            Trace trace = TRACES.get(sim.seed());
            sim.await("running", () -> trace.runs.size() == 1, LIMIT);
            sim.partition(List.of(old), others);

            sim.await("finished by the majority", () -> state(others.getFirst()) == State.SUCCEEDED, LIMIT);
            sim.runFor(DETECTED);
            assertEquals(State.SUSPENDED, state(old));
            String reason = old.jobs().status(JOB).error();
            assertTrue(
                    reason.contains("1 of the 3")
                            && reason.contains(others.getFirst().host()),
                    reason);
            refusesRequests(old);
            assertEquals(2, trace.runs.size(), "the isolated side starts nothing");
            sim.runFor(Duration.ofMinutes(1)); // the first attempt would have ended

            heal(sim, n);
            for (SimNode node : n) {
                assertEquals(State.SUCCEEDED, state(node));
                assertEquals(trace.runs.get(1), node.jobs().result(JOB));
                assertEquals(2, node.jobs().status(JOB).attempts());
            }
        });
    }

    /** The side of the coordinator holds two copies: it can still record a failure before it knows of the cut. */
    @Test
    void aFailureRecordedBeforeTheCutIsDetectedYieldsToTheSuccess() {
        AtomicInteger recorded = new AtomicInteger();
        Seeds.check(setup -> setup.nodes(c -> c.backupCount(2)), sim -> {
            SimNode[] n = start(sim, 5);
            Trace trace = TRACES.get(sim.seed());
            trace.failures = 1;
            trace.stages = List.of(Duration.ofMillis(500 + Math.floorMod(sim.seed() * 7919, 5000)));
            List<SimNode> copies = copies(JOB, n);
            List<SimNode> minority = copies.subList(0, 2);
            List<SimNode> majority =
                    Stream.of(n).filter(x -> !minority.contains(x)).toList();
            submit(majority.getFirst(), JOB);
            sim.await("running", () -> trace.runs.size() == 1, LIMIT);
            sim.partition(minority, majority);

            sim.await("finished by the majority", () -> state(majority.getFirst()) == State.SUCCEEDED, LIMIT);
            SimNode isolated = minority.getFirst();
            // It may still be detecting the cut, which allows nothing already.
            assertNotEquals(State.SUCCEEDED, state(isolated));
            assertNotEquals(Side.ALLOWED, side(isolated));
            List<String> runs = List.copyOf(trace.runs);
            sim.await(
                    "failed or suspended",
                    () -> state(isolated) == State.FAILED || state(isolated) == State.SUSPENDED,
                    DETECTED);
            assertEquals(runs, trace.runs);
            if (state(isolated) == State.FAILED) recorded.incrementAndGet();
            heal(sim, n);
            for (SimNode node : n) {
                assertEquals(State.SUCCEEDED, state(node));
                assertEquals(trace.runs.get(1), node.jobs().result(JOB));
            }
        });
        assertTrue(recorded.get() > 0 || Seeds.count() < 5, "no seed recorded the failure");
    }

    @Test
    void twoAgainstThreePublishesOnOneSide() {
        Seeds.check(setup -> setup.nodes(c -> c.backupCount(2)), sim -> {
            SimNode[] n = start(sim, 5, Duration.ofSeconds(40));
            List<SimNode> copies = copies(JOB, n);
            // by turns: the coordinator alone of the copies in the minority, then with another copy
            List<SimNode> minority = sim.seed() % 2 == 0
                    ? copies.subList(0, 2)
                    : List.of(
                            copies.getFirst(),
                            Stream.of(n)
                                    .filter(x -> !copies.contains(x))
                                    .findFirst()
                                    .orElseThrow());
            List<SimNode> majority =
                    Stream.of(n).filter(x -> !minority.contains(x)).toList();
            submit(minority.getLast(), JOB);
            Trace trace = TRACES.get(sim.seed());
            sim.await("running", () -> trace.runs.size() == 1, LIMIT);
            sim.partition(minority, majority);
            sim.runFor(DETECTED);
            for (SimNode node : minority) assertEquals(Side.SUSPENDED, side(node));
            for (SimNode node : majority) assertEquals(Side.ALLOWED, side(node));

            sim.await("finished by the majority", () -> state(majority.getFirst()) == State.SUCCEEDED, LIMIT);
            sim.runFor(Duration.ofMinutes(1));
            for (SimNode node : minority) assertNotEquals(State.SUCCEEDED, state(node));
            heal(sim, n);
            for (SimNode node : n) assertEquals(trace.runs.get(1), node.jobs().result(JOB));
            assertEquals(2, trace.runs.size());
        });
    }

    @Test
    void anEvenCutSuspendsBothSidesThenTheJobFinishes() {
        Seeds.check(sim -> {
            int half = sim.seed() % 2 == 0 ? 1 : 2;
            SimNode[] n = start(sim, 2 * half, Duration.ofSeconds(40));
            submit(n[0], JOB);
            Trace trace = TRACES.get(sim.seed());
            sim.await("running", () -> trace.runs.size() == 1, LIMIT);
            try (Logs logs = new Logs()) {
                sim.partition(List.of(n).subList(0, half), List.of(n).subList(half, 2 * half));
                sim.runFor(DETECTED);
                for (SimNode node : n) {
                    assertEquals(Side.SUSPENDED, side(node));
                    if (state(node) == null) continue; // both copies are on the other side
                    assertEquals(State.SUSPENDED, state(node));
                    refusesRequests(node);
                }
                sim.runFor(Duration.ofMinutes(2));
                assertEquals(1, trace.runs.size(), "no side starts a stage");
                for (SimNode node : n) assertNotEquals(State.SUCCEEDED, state(node));
                assertTrue(logs.lines.size() <= 2, "one line at most on each side: " + logs.lines);
                assertTrue(logs.lines.getFirst().contains("suspended"), logs.lines.getFirst());
            }
            heal(sim, n);
            sim.await("finished after the reunion", () -> state(n[0]) == State.SUCCEEDED, LIMIT);
            assertEquals(trace.runs.getLast(), n[2 * half - 1].jobs().result(JOB));
            assertEquals(2, trace.runs.size());
        });
    }

    /** Two members cannot reach each other, the third one reaches both. */
    @Test
    void aLinkLostBetweenTwoMembersOnly() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 3, Duration.ofSeconds(15));
            submit(n[2], JOB);
            Trace trace = TRACES.get(sim.seed());
            sim.await("running", () -> trace.runs.size() == 1, LIMIT);
            sim.partition(List.of(n[0]), List.of(n[1]));
            sim.runFor(Duration.ofMinutes(1));
            heal(sim, n);
            sim.await("finished", () -> state(n[2]) == State.SUCCEEDED, LIMIT);
            for (SimNode node : n)
                assertEquals(n[2].jobs().result(JOB), node.jobs().result(JOB));
        });
    }

    /** A coordinator frozen long enough to be replaced holds the registration itself: its answer comes too late. */
    @Test
    void theLateAnswerOfAReplacedCoordinatorIsRejected() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 3);
            SimNode old = holder(JOB, n);
            SimNode client = without(n, old).getFirst();
            Trace trace = TRACES.get(sim.seed());
            old.beforePublishing(() -> old.sleep(Duration.ofSeconds(1)));
            submit(client, JOB);
            sim.await("result computed", () -> trace.runs.size() == 1, LIMIT);
            sim.runFor(Duration.ofMillis(500));
            old.pause();
            sim.await("published by another member", () -> state(client) == State.SUCCEEDED, LIMIT);
            Object result = client.jobs().result(JOB);
            assertNotEquals(old.member().uuid(), result);
            old.resume();
            heal(sim, n);
            for (SimNode node : n) assertEquals(result, node.jobs().result(JOB));
            assertEquals(2, client.jobs().status(JOB).attempts());
        });
    }

    // --- members that come and go ---------------------------------------------------------------

    @Test
    void aCleanDepartureOfOneOfTwoSuspendsNothing() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 2, Duration.ofSeconds(10));
            submit(n[1], JOB);
            Trace trace = TRACES.get(sim.seed());
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 3000)));
            n[1].shutdown();
            for (int i = 0; i < 100 && state(n[0]) != State.SUCCEEDED; i++) {
                assertNotEquals(State.SUSPENDED, state(n[0]));
                sim.runFor(Duration.ofMillis(200));
            }
            sim.await("finished alone", () -> state(n[0]) == State.SUCCEEDED, LIMIT);
            assertEquals(trace.runs.getLast(), n[0].jobs().result(JOB));
            sim.runFor(DETECTED);
            assertEquals(Side.ALLOWED, side(n[0]));
        });
    }

    /** A new process at the address of the lost member is enough: with its identity, or with another one. */
    @Test
    void aCrashOfOneOfTwoSuspendsUntilTheMemberIsReplaced() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 2, Duration.ofSeconds(30));
            submit(n[0], JOB);
            Trace trace = TRACES.get(sim.seed());
            sim.await("running", () -> trace.runs.size() == 1, LIMIT);
            n[1].crash();
            sim.runFor(DETECTED);
            assertEquals(State.SUSPENDED, state(n[0]));
            sim.runFor(Duration.ofMinutes(1));
            assertEquals(State.SUSPENDED, state(n[0]));
            if (sim.seed() % 2 == 0) sim.start(n[1].host());
            else sim.startAnew(n[1].host());
            sim.await("finished", () -> state(n[0]) == State.SUCCEEDED, LIMIT);
            assertEquals(trace.runs.getLast(), n[0].jobs().result(JOB));
        });
    }

    @Test
    void aQuickRestartOfOneOfTwoSuspendsNothingForLong() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 2, Duration.ofSeconds(5));
            submit(n[0], JOB);
            Trace trace = TRACES.get(sim.seed());
            sim.await("running", () -> trace.runs.size() == 1, LIMIT);
            SimNode restarted = n[(int) (sim.seed() % 2)], other = n[(int) (1 - sim.seed() % 2)];
            restarted.crash();
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 900)));
            SimNode back = sim.start(restarted.host());
            sim.await("finished", () -> state(other) == State.SUCCEEDED, LIMIT);
            sim.await("known by both", () -> state(back) == State.SUCCEEDED, LIMIT);
            assertEquals(other.jobs().result(JOB), back.jobs().result(JOB));
        });
    }

    @Test
    void successiveCrashesLeaveTwoOfFive() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 5, Duration.ofSeconds(5));
            submit(n[4], JOB);
            for (int lost = 0; lost < 3; lost++) {
                n[lost].crash();
                sim.runFor(DETECTED);
                assertEquals(Side.ALLOWED, side(n[4]), "after " + (lost + 1) + " crashes");
            }
            sim.await("finished", () -> state(n[4]) == State.SUCCEEDED, LIMIT);
            n[3].crash();
            sim.runFor(DETECTED);
            assertEquals(Side.SUSPENDED, side(n[4]));
        });
    }

    /** The founder ends in the minority of the cluster that grew around it. */
    @Test
    void theReferenceFollowsTheGrowth() {
        Seeds.check(sim -> {
            TRACES.clear();
            TRACES.put(sim.seed(), new Trace());
            List<SimNode> n = new ArrayList<>();
            for (int size = 1; size <= 5; size++) {
                n.add(sim.start());
                sim.awaitMembers(size, n.toArray(SimNode[]::new));
                sim.await("reference of " + size, () -> n.stream().allMatch(x -> side(x) == Side.ALLOWED), LIMIT);
            }
            SimulatedClusterTest.awaitRedundancy(sim, n.getFirst(), Redundancy.SAFE);
            sim.runFor(DETECTED);
            sim.partition(n.subList(0, 2), n.subList(2, 5));
            sim.runFor(DETECTED);
            assertEquals(Side.SUSPENDED, side(n.get(0)));
            assertEquals(Side.SUSPENDED, side(n.get(1)));
            assertThrows(JobRefusedException.class, () -> submit(n.get(0), JOB));
            submit(n.get(4), JOB);
            sim.await("finished", () -> state(n.get(4)) == State.SUCCEEDED, LIMIT);
        });
    }

    @Test
    void aFullRestartStartsOver() {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 3);
            for (SimNode node : n) {
                if (sim.seed() % 2 == 0) node.crash();
                else node.shutdown();
            }
            sim.runFor(Duration.ofSeconds(sim.seed() % 10));
            SimNode[] back = Stream.of(n).map(x -> sim.start(x.host())).toArray(SimNode[]::new);
            sim.awaitMembers(3, back);
            SimulatedClusterTest.awaitRedundancy(sim, back[0], Redundancy.SAFE);
            submit(back[0], JOB);
            sim.await("finished", () -> state(back[0]) == State.SUCCEEDED, LIMIT);
            sim.runFor(DETECTED);
            for (SimNode node : back) assertEquals(Side.ALLOWED, side(node));
        });
    }

    @Test
    void liteMembersDoNotCount() {
        Seeds.check(
                setup -> setup.node("lite-1", c -> c.liteMember(true)).node("lite-2", c -> c.liteMember(true)), sim -> {
                    SimNode[] n = start(sim, 2, Duration.ofSeconds(40));
                    SimNode lite = sim.start("lite-1"), other = sim.start("lite-2");
                    sim.awaitMembers(4, n[0], n[1], lite, other);
                    submit(lite, JOB);
                    Trace trace = TRACES.get(sim.seed());
                    sim.await("running", () -> trace.runs.size() == 1, LIMIT);
                    sim.partition(List.of(n[0], lite, other), List.of(n[1]));
                    sim.runFor(DETECTED);
                    for (SimNode node : List.of(n[0], n[1], lite, other)) assertEquals(Side.SUSPENDED, side(node));
                    assertEquals(State.SUSPENDED, state(lite));
                    refusesRequests(lite);
                    heal(sim, n[0], n[1], lite, other);
                    sim.await("finished", () -> state(lite) == State.SUCCEEDED, LIMIT);
                    assertEquals(trace.runs.getLast(), lite.jobs().result(JOB));
                });
    }

    /** Cuts, crashes and restarts drawn at random: never two sides at once, and the job ends. */
    @Test
    void oneSideAtMostWhateverHappens() {
        Seeds.check(setup -> setup.nodes(c -> c.backupCount(2)), sim -> {
            Random random = new Random(sim.seed());
            int size = 3 + random.nextInt(3);
            SimNode[] n = start(sim, size, Duration.ofSeconds(20), Duration.ofSeconds(20), Duration.ofSeconds(20));
            submit(n[0], JOB);
            for (int round = 0; round < 4; round++) {
                List<SimNode> one = new ArrayList<>(), other = new ArrayList<>();
                for (SimNode node : n) (random.nextBoolean() ? one : other).add(node);
                sim.partition(one, other);
                if (random.nextInt(3) == 0) {
                    int i = random.nextInt(size);
                    n[i].crash();
                    sim.runFor(Duration.ofMillis(random.nextInt(12_000)));
                    boolean first = one.remove(n[i]);
                    other.remove(n[i]);
                    n[i] = sim.start(n[i].host());
                    (first ? one : other).add(n[i]);
                    TRACES.get(sim.seed()).nodes = byUuid(n);
                    // a process started on a side cut off from all the others founds its own cluster
                    if ((first ? one : other).size() == 1) sim.heal();
                } else {
                    sim.runFor(DETECTED);
                    assertTrue(
                            one.stream().noneMatch(x -> side(x) == Side.ALLOWED)
                                    || other.stream().noneMatch(x -> side(x) == Side.ALLOWED),
                            () -> "both sides may run: " + one + " and " + other);
                }
                sim.runFor(Duration.ofMillis(random.nextInt(10_000)));
                sim.heal();
                sim.runFor(Duration.ofMillis(random.nextInt(20_000)));
            }
            heal(sim, n);
            for (SimNode node : n) assertEquals(Side.ALLOWED, side(node));
            if (state(n[0]) == null) return; // every copy crashed
            sim.await("finished", () -> state(n[0]) == State.SUCCEEDED, LIMIT);
            for (SimNode node : n)
                assertEquals(n[0].jobs().result(JOB), node.jobs().result(JOB));
        });
    }

    // --- the scenario -------------------------------------------------------------------------

    /** {@code count} data members that hold every copy; attempts of the job take {@code stages}. */
    private static SimNode[] start(Simulation sim, int count, Duration... stages) {
        TRACES.clear(); // a trace keeps its whole simulation reachable
        Trace trace = new Trace();
        TRACES.put(sim.seed(), trace);
        SimNode[] n = Stream.generate(sim::start).limit(count).toArray(SimNode[]::new);
        sim.awaitMembers(count, n);
        SimulatedClusterTest.awaitRedundancy(sim, n[0], Redundancy.SAFE);
        sim.await("agreed", () -> Stream.of(n).allMatch(x -> side(x) == Side.ALLOWED), LIMIT);
        sim.runFor(Duration.ofSeconds(10)); // the reference counts them all
        trace.nodes = byUuid(n);
        trace.stages = List.of(stages);
        return n;
    }

    private static Map<String, SimNode> byUuid(SimNode... nodes) {
        return Stream.of(nodes)
                .collect(java.util.stream.Collectors.toMap(x -> x.member().uuid(), x -> x));
    }

    /** A job of one stage whose result is the member that gave it and its attempt. */
    private static void submit(SimNode node, String job) {
        long seed = TRACES.keySet().iterator().next();
        String[] members =
                node.members().stream().map(io.fginc.legio.Member::uuid).toArray(String[]::new);
        node.jobs()
                .submitDetached(
                        job,
                        JobDefinition.of(ctx -> {
                                    Trace trace = TRACES.get(seed);
                                    String self = ctx.member().uuid();
                                    String run;
                                    int attempt;
                                    synchronized (trace) {
                                        attempt = trace.runs.size();
                                        run = self + "#" + attempt;
                                        trace.runs.add(run);
                                    }
                                    if (attempt < trace.stages.size())
                                        trace.nodes.get(self).sleep(trace.stages.get(attempt));
                                    if (attempt < trace.failures) throw new IllegalStateException("attempt " + attempt);
                                    return run;
                                })
                                .controlledBy(members));
    }

    private static State state(SimNode node) {
        var status = node.jobs().status(JOB);
        return status == null ? null : status.state();
    }

    private static Side side(SimNode node) {
        var side = node.node().side();
        return side.allowed() ? Side.ALLOWED : side.suspended() != null ? Side.SUSPENDED : Side.SETTLING;
    }

    private static void refusesRequests(SimNode node) {
        for (var request : List.<Runnable>of(
                () -> submit(node, JOB),
                () -> submit(node, "another"),
                () -> node.jobs().cancel(JOB),
                () -> node.jobs().remove(JOB))) {
            var refused = assertThrows(JobRefusedException.class, request::run);
            assertEquals(JobRefusedException.Reason.UNAVAILABLE, refused.reason());
            assertTrue(refused.getMessage().contains("suspended"), refused.getMessage());
        }
    }

    /** Reunites the members, past the periodic reading of every registration. */
    private static void heal(Simulation sim, SimNode... nodes) {
        sim.heal();
        sim.awaitMembers(nodes.length, nodes);
        sim.runFor(Duration.ofSeconds(40));
    }

    private static List<SimNode> without(SimNode[] nodes, SimNode excluded) {
        return Stream.of(nodes).filter(x -> x != excluded).toList();
    }

    private static SimNode holder(String job, SimNode... nodes) {
        return copies(job, nodes).getFirst();
    }

    /** The members that hold the registration of {@code job}, its primary first. */
    private static List<SimNode> copies(String job, SimNode... nodes) {
        var partitions = nodes[0].node().partitions();
        int p = partitions.partitionOf(nodes[0].node().serializer().toBytes(job));
        return partitions.table().replicas(p).stream()
                .map(m -> Stream.of(nodes)
                        .filter(x -> x.member().equals(m))
                        .findFirst()
                        .orElseThrow())
                .toList();
    }

    /** What the jobs log while open. */
    private static final class Logs extends Handler implements AutoCloseable {
        final List<String> lines = new CopyOnWriteArrayList<>();
        private final Logger logger = Logger.getLogger("io.fginc.legio.ClusterJobs");

        Logs() {
            logger.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            lines.add(record.getMessage());
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }
}
