package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterJobs.Kind;
import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.Redundancy;
import io.fginc.legio.internal.cluster.ClusterView;
import io.fginc.legio.internal.cluster.MembershipListener;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Named jobs, schedules and services do not stay claimed by a live member that does not work on them, and a
 * member that does is left alone. Over many seeds ({@link Seeds}).
 */
class SimulatedAttachedJobsTest {
    private static final Duration LIMIT = Duration.ofMinutes(5);
    private static final Duration STAGE = Duration.ofMinutes(1);
    private static final String NAME = "closing";

    /**
     * The name of a claim, {@code submission#attempt@member}, and the answer that follows it. Only the question
     * put to the owner of a claim and its answer carry such a name.
     */
    private static final Pattern CLAIM = Pattern.compile("#(\\d+@[0-9a-f-]{36})(.)", Pattern.DOTALL);

    /** What the code of a job tells its test, by seed: that code runs in this JVM. */
    private static final Map<Long, Trace> TRACES = new ConcurrentHashMap<>();

    private static final class Trace {
        volatile Map<String, SimNode> nodes;
        volatile String name;
        final AtomicInteger runs = new AtomicInteger();
        /** Ticks completed by a schedule, seconds spent by a service. */
        final AtomicInteger beats = new AtomicInteger();
        /** When each tick of a schedule started, in periods of 20 s. */
        final ConcurrentLinkedQueue<Long> ticks = new ConcurrentLinkedQueue<>();
        /** Which run of a service gave each beat. */
        final ConcurrentLinkedQueue<Integer> beating = new ConcurrentLinkedQueue<>();

        /** What the owners of claims answered, {@code true} for "mine". */
        final ConcurrentLinkedQueue<Boolean> answers = new ConcurrentLinkedQueue<>();
        /** Claims disowned by a member that was working on them. Always empty. */
        final ConcurrentLinkedQueue<String> disownedAtWork = new ConcurrentLinkedQueue<>();

        void answered(byte[] answer) {
            Matcher claim = claim(answer);
            if (!claim.find()) return;
            boolean mine = claim.group(2).charAt(0) != 0;
            answers.add(mine);
            if (mine) return;
            String attempt = claim.group(1);
            SimNode owner = nodes.get(attempt.substring(attempt.indexOf('@') + 1));
            if (attempt.equals(owner.attemptInProgress(name))) disownedAtWork.add(attempt);
        }

        /** No run of the service beats again after another one has started. */
        void assertOneServiceAtATime() {
            Set<Integer> stopped = new HashSet<>();
            int last = 0;
            for (int run : beating) {
                if (run == last) continue;
                stopped.add(last);
                assertTrue(!stopped.contains(run), () -> "two services at once " + beating);
                last = run;
            }
        }
    }

    // --- claims without work ------------------------------------------------------------------

    @Test
    void aJobClaimedWithoutWorkRunsAgain() {
        claimedWithoutWork(Kind.JOB);
    }

    @Test
    void aScheduleClaimedWithoutWorkGoesOnWithItsNextTick() {
        claimedWithoutWork(Kind.CRON);
    }

    @Test
    void aServiceClaimedWithoutWorkStartsAgain() {
        claimedWithoutWork(Kind.SERVICE);
    }

    private static void claimedWithoutWork(Kind kind) {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 3);
            Trace trace = TRACES.get(sim.seed());
            register(sim, kind, n[0], NAME, Duration.ofSeconds(20));
            sim.await("running", () -> trace.runs.get() == 1, LIMIT);
            SimNode owner = holder(NAME, n);
            SimNode idle = Stream.of(n).filter(x -> x != owner).findFirst().orElseThrow();
            // Without an answer nothing is released: the claim may be real.
            sim.network().dropRequests(SimulatedAttachedJobsTest::asksTheOwner);
            assertTrue(idle.claimIdly(NAME));
            sim.runFor(STAGE);
            assertEquals(State.RUNNING, n[0].jobs().status(NAME).state());
            assertEquals(idle.member().uuid(), n[0].jobs().status(NAME).owner());
            assertEquals(1, trace.runs.get());
            sim.network().dropRequests((from, bytes) -> false);
            goesOn(sim, kind, n[0], trace);
            assertEquals(Set.of(), Set.copyOf(trace.disownedAtWork));
            trace.assertOneServiceAtATime();
            assertTrue(trace.answers.contains(false));
            assertEquals(
                    trace.ticks.size(), new HashSet<>(trace.ticks).size(), () -> "a tick ran twice " + trace.ticks);
        });
    }

    // --- claims with work ---------------------------------------------------------------------

    @Test
    void aLongStageAwayFromItsRegistrationRunsOnce() {
        away((sim, client, owner, name) -> {
            endsAfter(1, sim, client, name);
            assertTrue(TRACES.get(sim.seed()).answers.size() > 5, "the owner is asked");
        });
    }

    @Test
    void aLongStageWhoseOwnerDoesNotAnswerRunsOnce() {
        away((sim, client, owner, name) -> {
            sim.network().dropRequests(SimulatedAttachedJobsTest::asksTheOwner);
            endsAfter(1, sim, client, name);
        });
    }

    /**
     * Some answers come after the member that asked gave up. Probes come late as well: when a live member is
     * declared dead, the job may be taken over as after a crash.
     */
    @Test
    void aLongStageWhoseOwnerAnswersLateRunsOnce() {
        away((sim, client, owner, name) -> {
            AtomicInteger declaredDead = new AtomicInteger();
            for (SimNode node : TRACES.get(sim.seed()).nodes.values())
                node.membership().addListener(new MembershipListener() {
                    @Override
                    public void viewChanged(ClusterView previous, ClusterView view) {
                        if (!view.members().containsAll(previous.members())) declaredDead.incrementAndGet();
                    }
                });
            sim.network().latency(Duration.ofMillis(100), Duration.ofMillis(900));
            sim.await("finished", () -> client.jobs().status(name).state() == State.SUCCEEDED, LIMIT);
            if (declaredDead.get() == 0)
                assertEquals(1, TRACES.get(sim.seed()).runs.get());
        });
    }

    @Test
    void aQuickRestartOfTheOwnerRunsTheJobOnceMore() {
        away((sim, client, owner, name) -> {
            owner.crash();
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 900)));
            sim.start(owner.host());
            endsAfter(2, sim, client, name);
        });
    }

    private static void endsAfter(int runs, Simulation sim, SimNode client, String name) {
        sim.await("finished", () -> client.jobs().status(name).state() == State.SUCCEEDED, LIMIT);
        assertEquals(runs, client.jobs().result(name));
        assertEquals(runs, TRACES.get(sim.seed()).runs.get());
    }

    @FunctionalInterface
    private interface Away {
        void run(Simulation sim, SimNode client, SimNode owner, String name);
    }

    /** {@code owner} runs a job of one minute, whose registration went to a member that came back. */
    private static void away(Away scenario) {
        Seeds.check(sim -> {
            SimNode[] n = start(sim, 4);
            SimNode away = n[3];
            String name = Stream.iterate(0, i -> i + 1)
                    .map(i -> NAME + "-" + i)
                    .filter(id -> holder(id, n) == away)
                    .findFirst()
                    .orElseThrow();
            away.shutdown();
            SimNode[] left = {n[0], n[1], n[2]};
            sim.awaitMembers(3, left);
            SimulatedClusterTest.awaitRedundancy(sim, n[0], Redundancy.SAFE);
            SimNode owner = holder(name, left);
            SimNode client = owner == n[0] ? n[1] : n[0];
            register(sim, Kind.JOB, client, name, STAGE);
            sim.await("running", () -> TRACES.get(sim.seed()).runs.get() == 1, LIMIT);
            SimNode back = sim.start(away.host());
            SimNode[] all = {n[0], n[1], n[2], back};
            sim.awaitMembers(4, all);
            SimulatedClusterTest.awaitRedundancy(sim, client, Redundancy.SAFE);
            TRACES.get(sim.seed()).nodes = byUuid(all);
            assertEquals(back, holder(name, all));
            assertEquals(owner.member().uuid(), client.jobs().status(name).owner());
            scenario.run(sim, client, owner, name);
            assertEquals(Set.of(), Set.copyOf(TRACES.get(sim.seed()).disownedAtWork));
        });
    }

    // --- cuts, crashes and restarts drawn at random -------------------------------------------

    @Test
    void aJobEndsWhateverHappens() {
        whateverHappens(Kind.JOB);
    }

    @Test
    void aScheduleGoesOnWhateverHappens() {
        whateverHappens(Kind.CRON);
    }

    @Test
    void aServiceGoesOnWhateverHappens() {
        whateverHappens(Kind.SERVICE);
    }

    private static void whateverHappens(Kind kind) {
        Seeds.check(setup -> setup.nodes(c -> c.backupCount(2)), sim -> {
            Random random = new Random(sim.seed());
            int size = 3 + random.nextInt(3);
            SimNode[] n = start(sim, size);
            Trace trace = TRACES.get(sim.seed());
            register(sim, kind, n[0], NAME, Duration.ofSeconds(20));
            for (int round = 0; round < 4; round++) {
                List<SimNode> one = new ArrayList<>(), other = new ArrayList<>();
                for (SimNode node : n) (random.nextBoolean() ? one : other).add(node);
                sim.partition(one, other);
                if (random.nextInt(3) == 0) {
                    int i = random.nextInt(size);
                    n[i].crash();
                    sim.runFor(Duration.ofMillis(random.nextInt(12_000)));
                    List<SimNode> side = one.remove(n[i]) ? one : other;
                    side.remove(n[i]);
                    n[i] = sim.start(n[i].host());
                    side.add(n[i]);
                    trace.nodes = byUuid(n);
                    // alone on its side, a new process would found its own cluster
                    if (side.size() == 1) sim.heal();
                } else sim.runFor(Duration.ofSeconds(20));
                sim.runFor(Duration.ofMillis(random.nextInt(10_000)));
                sim.heal();
                sim.runFor(Duration.ofMillis(random.nextInt(20_000)));
            }
            sim.awaitMembers(size, n);
            SimulatedClusterTest.awaitRedundancy(sim, n[0], Redundancy.SAFE);
            sim.runFor(Duration.ofSeconds(2)); // the services of the former sides stop
            trace.beating.clear();
            sim.runFor(STAGE);
            if (n[0].jobs().status(NAME) == null) return; // every copy crashed
            goesOn(sim, kind, n[0], trace);
            assertEquals(Set.of(), Set.copyOf(trace.disownedAtWork));
            trace.assertOneServiceAtATime();
        });
    }

    // --- the scenario -------------------------------------------------------------------------

    private static SimNode[] start(Simulation sim, int count) {
        SimNode[] n = Stream.generate(sim::start).limit(count).toArray(SimNode[]::new);
        sim.awaitMembers(count, n);
        SimulatedClusterTest.awaitRedundancy(sim, n[0], Redundancy.SAFE);
        Trace trace = new Trace();
        trace.nodes = byUuid(n);
        TRACES.clear(); // a trace keeps its whole simulation reachable
        TRACES.put(sim.seed(), trace);
        sim.network().observeAnswers(trace::answered);
        return n;
    }

    /** A job whose first six runs last {@code stage}, a schedule of 10 s every 20 s, or an endless service. */
    private static void register(Simulation sim, Kind kind, SimNode node, String name, Duration stage) {
        long seed = sim.seed();
        TRACES.get(seed).name = name;
        switch (kind) {
            case JOB ->
                node.jobs().submit(name, ctx -> {
                    Trace trace = TRACES.get(seed);
                    int run = trace.runs.incrementAndGet();
                    if (run <= 6) trace.nodes.get(ctx.member().uuid()).sleep(stage);
                    return run;
                });
            case CRON ->
                node.jobs().schedule(name, "*/20 * * * * *", ctx -> {
                    Trace trace = TRACES.get(seed);
                    SimNode here = trace.nodes.get(ctx.member().uuid());
                    trace.runs.incrementAndGet();
                    trace.ticks.add(here.node().clock().millis() / 20_000);
                    here.sleep(Duration.ofSeconds(10));
                    return trace.beats.incrementAndGet();
                });
            case SERVICE ->
                node.jobs().service(name, ctx -> {
                    Trace trace = TRACES.get(seed);
                    SimNode here = trace.nodes.get(ctx.member().uuid());
                    int run = trace.runs.incrementAndGet();
                    while (!Thread.currentThread().isInterrupted()) {
                        trace.beating.add(run);
                        here.sleep(Duration.ofSeconds(1));
                        trace.beats.incrementAndGet();
                    }
                    return null;
                });
        }
    }

    private static void goesOn(Simulation sim, Kind kind, SimNode node, Trace trace) {
        int beats = trace.beats.get();
        sim.await(
                kind + " goes on",
                () -> kind == Kind.JOB
                        ? node.jobs().status(NAME).state() == State.SUCCEEDED
                        : trace.beats.get() > beats + 2,
                LIMIT);
    }

    private static boolean asksTheOwner(String from, byte[] request) {
        return claim(request).find();
    }

    private static Matcher claim(byte[] message) {
        return CLAIM.matcher(new String(message, StandardCharsets.ISO_8859_1));
    }

    /** The member that sweeps {@code name}: the primary of its identifier. */
    private static SimNode holder(String name, SimNode... nodes) {
        var partitions = nodes[0].node().partitions();
        int p = partitions.partitionOf(nodes[0].node().serializer().toBytes(name));
        return byUuid(nodes).get(partitions.table().primary(p).uuid());
    }

    private static Map<String, SimNode> byUuid(SimNode... nodes) {
        return Stream.of(nodes).collect(Collectors.toMap(x -> x.member().uuid(), x -> x));
    }
}
