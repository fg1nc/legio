package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.Mandatum;
import io.fginc.legio.PartitionMapper;
import io.fginc.legio.Redundancy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * A detached job whose coordinator (the member that holds its claim) dies at a chosen moment ends on
 * another member with the exact result. Over many seeds ({@link Seeds}).
 */
class SimulatedCoordinatorLossTest {
    private static final Duration LIMIT = Duration.ofMinutes(2);
    private static final String JOB = "closing";

    /** What the code of a job tells its test, by seed: that code runs in this JVM. */
    private static final Map<Long, Probe> PROBES = new ConcurrentHashMap<>();

    private static final class Probe {
        /** The member that dies. */
        volatile SimNode coordinator;

        final AtomicBoolean reached = new AtomicBoolean();
        final AtomicInteger calls = new AtomicInteger();

        /** Stops the calling task of the coordinator here, the first time, long enough to kill it. */
        void stopHere() {
            if (coordinator != null && reached.compareAndSet(false, true)) coordinator.sleep(Duration.ofSeconds(1));
        }
    }

    @FunctionalInterface
    private interface Loss {
        /** Submits the job from {@code client} and kills the probe's coordinator. */
        void run(Simulation sim, SimNode client, Probe probe, JobDefinition job);
    }

    @Test
    void afterTheReceipt() {
        lose(Code.PLAIN, (sim, client, probe, job) -> {
            client.jobs().submitDetached(JOB, job);
            // up to one sweep: before the claim, just after it, during the first steps
            sim.runFor(within(sim, Duration.ofMillis(250)));
        });
    }

    @Test
    void duringAStage() {
        lose(Code.SLOW_STEP, (sim, client, probe, job) -> {
            client.jobs().submitDetached(JOB, job);
            sim.await("second stage started", probe.reached::get, LIMIT);
            assertEquals(1, client.jobs().status(JOB).completedSteps());
        });
    }

    @Test
    void whileContributionsArrive() {
        lose(Code.SLOW_MAPPER, (sim, client, probe, job) -> {
            client.jobs().submitDetached(JOB, job);
            sim.await("a partition mapped", () -> probe.calls.get() > 0, LIMIT);
            sim.runFor(within(sim, Duration.ofMillis(5)));
        });
    }

    @Test
    void duringTheReduction() {
        lose(Code.SLOW_REDUCER, (sim, client, probe, job) -> {
            client.jobs().submitDetached(JOB, job);
            sim.await("reduction started", probe.reached::get, LIMIT);
        });
    }

    @Test
    void betweenTheLastContributionAndThePublication() {
        lose(Code.PLAIN, (sim, client, probe, job) -> {
            probe.coordinator.beforePublishing(probe::stopHere);
            client.jobs().submitDetached(JOB, job);
            sim.await("result computed", probe.reached::get, LIMIT);
            assertEquals(State.RUNNING, client.jobs().status(JOB).state());
        });
    }

    @Test
    void duringThePublication() {
        lose(Code.PLAIN, (sim, client, probe, job) -> {
            probe.coordinator.beforePublishing(() -> probe.reached.set(true));
            client.jobs().submitDetached(JOB, job);
            sim.await("result computed", probe.reached::get, LIMIT);
            // up to one sweep and the write: before it, copied or not, acknowledged or not
            sim.runFor(within(sim, Duration.ofMillis(210)));
        });
    }

    /**
     * The registration of a running job goes back to a member that returns, then the coordinator restarts
     * with the same identity before anyone declares it dead. Its new process knows nothing of the job:
     * the member that holds the registration takes it over.
     */
    @Test
    void aQuickRestartOfTheCoordinatorReleasesItsClaim() {
        runningAwayFromItsRegistration((sim, client, probe, job) -> {
            probe.coordinator.crash();
            sim.runFor(within(sim, Duration.ofMillis(900)));
            sim.start(probe.coordinator.host());
            sim.await("taken over", () -> succeeded(client, job), LIMIT);
            assertEquals(2, client.jobs().result(job), "the answer of the second attempt");
            assertEquals(2, client.jobs().status(job).attempts());
        });
    }

    /**
     * A coordinator frozen long enough to be replaced finishes its stage afterwards: the member that holds
     * the registration refuses its answer.
     */
    @Test
    void theLateAnswerOfAReplacedCoordinatorIsRefused() {
        runningAwayFromItsRegistration((sim, client, probe, job) -> {
            probe.coordinator.pause();
            sim.await("taken over", () -> succeeded(client, job), LIMIT);
            sim.runFor(STAGE); // the frozen stage ends with the thaw
            probe.coordinator.resume();
            sim.awaitMembers(4, client, probe.coordinator);
            sim.runFor(Duration.ofSeconds(40)); // past the periodic reading of every registration
            assertEquals(State.SUCCEEDED, client.jobs().status(job).state());
            assertEquals(2, client.jobs().result(job), "the answer of the second attempt");
            assertEquals(2, client.jobs().status(job).attempts());
        });
    }

    /** The claim of a member that is alive but no longer works on the job. */
    @Test
    void aClaimWithoutWorkBehindItIsReleased() {
        runningAwayFromItsRegistration((sim, client, probe, job) -> {
            probe.coordinator.forget(job);
            sim.await("taken over", () -> succeeded(client, job), LIMIT);
            assertEquals(2, client.jobs().result(job), "the answer of the second attempt");
        });
    }

    /** A long stage is left alone, however often its owner is asked about it. */
    @Test
    void aLongStageAwayFromItsRegistrationRunsOnce() {
        runningAwayFromItsRegistration((sim, client, probe, job) -> {
            sim.await("finished", () -> succeeded(client, job), LIMIT);
            assertEquals(1, client.jobs().result(job));
            assertEquals(1, probe.calls.get());
        });
    }

    // --- the scenario -------------------------------------------------------------------------

    /** How long the first attempt of the job of {@link #runningAwayFromItsRegistration} takes. */
    private static final Duration STAGE = Duration.ofMinutes(1);

    @FunctionalInterface
    private interface Away {
        void run(Simulation sim, SimNode client, Probe probe, String job);
    }

    /** Four data members; the coordinator runs {@code job}, another member holds its registration. Its result is the attempt that gave it. */
    private static void runningAwayFromItsRegistration(Away scenario) {
        Seeds.check(sim -> {
            Probe probe = probe(sim);
            long seed = sim.seed();
            SimNode a = sim.start(), b = sim.start(), c = sim.start(), away = sim.start();
            sim.awaitMembers(4, a, b, c, away);
            String job = Stream.iterate(0, i -> i + 1)
                    .map(i -> JOB + "-" + i)
                    .filter(id -> holds(away, id))
                    .findFirst()
                    .orElseThrow();
            away.shutdown();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            probe.coordinator = holder(job, a, b, c);
            SimNode client = probe.coordinator == a ? b : a;
            client.jobs().submitDetached(job, JobDefinition.of(ctx -> {
                Probe p = PROBES.get(seed);
                int attempt = p.calls.incrementAndGet();
                if (attempt == 1) p.coordinator.sleep(STAGE);
                return attempt;
            }));
            sim.await("stage running", () -> probe.calls.get() == 1, LIMIT);

            SimNode back = sim.start(away.host());
            sim.awaitMembers(4, a, b, c, back);
            SimulatedClusterTest.awaitRedundancy(sim, client, Redundancy.SAFE);
            assertTrue(holds(back, job));
            assertEquals(State.RUNNING, client.jobs().status(job).state());
            scenario.run(sim, client, probe, job);
        });
    }

    private enum Code {
        PLAIN,
        SLOW_STEP,
        SLOW_MAPPER,
        SLOW_REDUCER
    }

    /** Three data members, the coordinator among them; the job counts partitions and adds 60 payments. */
    private static void lose(Code code, Loss loss) {
        Seeds.check(sim -> {
            Probe probe = probe(sim);
            SimNode a = sim.start(), b = sim.start(), c = sim.start();
            sim.awaitMembers(3, a, b, c);
            probe.coordinator = holder(JOB, a, b, c);
            List<SimNode> survivors = List.of(a, b, c).stream()
                    .filter(n -> n != probe.coordinator)
                    .toList();
            SimNode client = survivors.getFirst();
            var payments = client.<String, Long>map("payments");
            long total = 0;
            for (long i = 1; i <= 60; i++) {
                payments.put("p-" + i, i * 100);
                total += i * 100;
            }
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);

            loss.run(sim, client, probe, job(sim.seed(), code));
            probe.coordinator.crash();

            sim.await("finished", () -> succeeded(client, JOB), LIMIT);
            int partitions = client.node().partitions().partitionCount();
            assertArrayEquals(
                    new long[] {partitions, 2 * total}, (long[]) client.jobs().result(JOB));
            assertTrue(client.jobs().status(JOB).attempts() <= 4, "one replay at most of each of the two stages");
        });
    }

    private static JobDefinition job(long seed, Code code) {
        PartitionMapper<String, Long, long[]> subtotal = entries -> {
            long sum = entries.mapToLong(e -> e.getValue()).sum();
            if (code == Code.SLOW_MAPPER) PROBES.get(seed).calls.incrementAndGet();
            return new long[] {1, sum};
        };
        Mandatum.Reducer<long[]> add = (x, y) -> {
            if (code == Code.SLOW_REDUCER) PROBES.get(seed).stopHere();
            return new long[] {x[0] + y[0], x[1] + y[1]};
        };
        return JobDefinition.of(Mandatum.aggregate("payments", subtotal, add), (ctx, previous) -> {
            if (code == Code.SLOW_STEP) PROBES.get(seed).stopHere();
            long[] sum = (long[]) previous;
            return new long[] {sum[0], 2 * sum[1]};
        });
    }

    private static Probe probe(Simulation sim) {
        Probe probe = new Probe();
        PROBES.clear(); // a probe keeps its whole simulation reachable
        PROBES.put(sim.seed(), probe);
        return probe;
    }

    /** The member that sweeps {@code job}: the primary of its identifier. */
    private static SimNode holder(String job, SimNode... nodes) {
        for (SimNode node : nodes) if (holds(node, job)) return node;
        throw new AssertionError("No primary for " + job);
    }

    private static boolean holds(SimNode node, String job) {
        var partitions = node.node().partitions();
        int p = partitions.partitionOf(node.node().serializer().toBytes(job));
        return node.member().equals(partitions.table().primary(p));
    }

    private static boolean succeeded(SimNode node, String job) {
        return node.jobs().status(job).state() == State.SUCCEEDED;
    }

    private static Duration within(Simulation sim, Duration max) {
        return Duration.ofNanos(Math.floorMod(sim.seed() * 7_919_317, max.toNanos()));
    }
}
