package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.raft.RaftProbe;
import io.fginc.legio.raft.RegistryMachine;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

class SimulatedDatasetRecoveryTest {
    private static final Duration WITHIN = Duration.ofSeconds(60);
    private static final UnaryOperator<Simulation.Builder> ROLES = builder -> builder.mapsOnly()
            .nodes(c ->
                    c.partitionCount(7).operationTimeout(Duration.ofSeconds(4)).cpVoters("A", "B", "D"))
            .node("node-1", c -> c.nodeId("A"))
            .node("node-2", c -> c.nodeId("B"))
            .node("node-3", c -> c.nodeId("C").liteMember(true).service(Datasets.SERVICE))
            .node("node-4", c -> c.nodeId("D").liteMember(true).service(Datasets.SERVICE));

    private static void ready(Simulation sim, SimNode... nodes) {
        sim.awaitMembers(nodes.length, nodes);
        sim.await(
                "registry leader",
                () -> java.util.Arrays.stream(nodes)
                        .anyMatch(n -> RaftProbe.leading(n.raftGroups().group("legio.engines", RegistryMachine::new))),
                WITHIN);
    }

    @Test
    void aCallerWithoutWorkersCanReattachToTheAcceptedPlanAfterTheFirstWorkerLeaves() {
        Seeds.check(ROLES, sim -> {
            var a = sim.start();
            var b = sim.start();
            var c = sim.start();
            var d = sim.start();
            ready(sim, a, b, c, d);
            sim.await(
                    "both Dataset workers",
                    () -> a.node().services().targets(Datasets.SERVICE).size() == 2,
                    WITHIN);
            var caller = io.fginc.legio.dataset.client.DatasetClient.connect(a.memberApi());
            a.map("prices").put("apple", "3");
            var first = caller.fromMap("prices").countRecoverable("remote");
            assertEquals("resume.remote", first.id());
            String owner =
                    a.node().services().targets(Datasets.SERVICE).getFirst().uuid();
            var survivor = owner.equals("C") ? d : c;
            (owner.equals("C") ? c : d).crash();
            sim.awaitMembers(3, a, b, survivor);
            sim.await(
                    "surviving Dataset worker",
                    () -> a.node().services().targets(Datasets.SERVICE).size() == 1,
                    WITHIN);
            var replay = caller.fromMap("prices").countRecoverable("remote");
            assertEquals(1L, sim.result(replay.result(), WITHIN));
            assertEquals(owner, caller.job(first.id()).orElseThrow().submitter());
            assertEquals(1, caller.jobs().size());
            assertThrows(LegioException.class, () -> caller.fromMap("other").countRecoverable("remote"));
        });
    }

    @Test
    void movePlanLoseCoordinatorAndFenceItsReturn() {
        Seeds.check(ROLES, sim -> {
            var a = sim.start();
            var b = sim.start();
            var c = sim.start();
            var d = sim.start();
            ready(sim, a, b, c, d);
            a.map("prices").put("apple", "3");
            var job = c.datasets().fromMap("prices").countRecoverable("invoice");
            c.pause();
            var key = a.node()
                    .maps()
                    .entries("__legio.service:dataset/plans")
                    .getFirst()
                    .key();
            int p = a.node().partitions().partitionOf(key);
            var original = a.node().partitions().table().primary(p);
            var survivor = original.equals(a.member()) ? b : a;
            (survivor == a ? b : a).crash();
            var replacement = sim.start();
            sim.awaitMembers(3, survivor, d, replacement);
            assertNotEquals(original, survivor.node().partitions().table().primary(p));
            var retry = d.datasets().fromMap("prices").countRecoverable("invoice");
            assertEquals(job.id(), retry.id());
            assertEquals(1L, sim.result(retry.result(), WITHIN));
            var committed = d.datasets().job(job.id()).orElseThrow();
            assertEquals("C", committed.submitter());
            assertEquals("D", committed.coordinator());
            assertTrue(committed.mandate() >= 2);
            assertEquals(DatasetJob.Status.SUCCEEDED, committed.status());
            survivor.map("prices").put("pear", "4");
            c.resume();
            sim.awaitMembers(4, survivor, c, d, replacement);
            sim.runFor(Duration.ofSeconds(15));
            assertEquals(committed, c.datasets().job(job.id()).orElseThrow());
            assertEquals(
                    1L,
                    sim.result(
                            c.datasets()
                                    .fromMap("prices")
                                    .countRecoverable("invoice")
                                    .result(),
                            WITHIN));
            assertEquals(2L, sim.result(d.datasets().fromMap("prices").countAsync(), WITHIN));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> d.datasets().fromMap("other").countRecoverable("invoice"));
            assertEquals(1, d.datasets().jobs().size());
            assertTrue(survivor.node()
                    .maps()
                    .entries("__legio.service:dataset/jobs")
                    .isEmpty());
        });
    }

    @Test
    void takeoverUsesCommittedPartitionsEvenIfTheSourceHasChanged() {
        // Leave time between committing all partition references and validating the final result.
        Seeds.check(
                builder -> ROLES.apply(builder)
                        .nodes(conf -> conf.partitionCount(31).cpVoters("A", "B", "D"))
                        .latency(Duration.ofMillis(1), Duration.ofMillis(1)),
                sim -> {
                    var a = sim.start();
                    var b = sim.start();
                    var c = sim.start();
                    var d = sim.start();
                    ready(sim, a, b, c, d);
                    a.map("prices").put("apple", "3");
                    var job = c.datasets().fromMap("prices").countRecoverable("checkpoint");
                    DatasetJob checkpoint = d.datasets().job(job.id()).orElseThrow();
                    for (int i = 0; i < 100 && checkpoint.done() < checkpoint.tasks(); i++)
                        checkpoint = d.datasets().job(job.id()).orElseThrow();
                    assertEquals(checkpoint.tasks(), checkpoint.done());
                    assertEquals(DatasetJob.Status.RUNNING, checkpoint.status());
                    c.crash();
                    a.map("prices").put("pear", "4");
                    sim.awaitMembers(3, a, b, d);
                    var replay = d.datasets().fromMap("prices").countRecoverable("checkpoint");
                    assertEquals(1L, sim.result(replay.result(), WITHIN));
                    var end = d.datasets().job(job.id()).orElseThrow();
                    assertEquals(2L, end.mandate());
                    assertEquals(checkpoint.stages(), end.stages());
                    assertEquals(2L, sim.result(d.datasets().fromMap("prices").countAsync(), WITHIN));
                });
    }

    @Test
    void aSingleVoterCannotTakeOverOrAcceptWork() {
        Seeds.check(ROLES, sim -> {
            var a = sim.start();
            var b = sim.start();
            var c = sim.start();
            var d = sim.start();
            ready(sim, a, b, c, d);
            a.map("prices").put("apple", "3");
            var job = c.datasets().fromMap("prices").countRecoverable("invoice");
            c.crash();
            sim.partition(List.of(d), List.of(a, b));
            sim.runFor(Duration.ofSeconds(15));
            assertThrows(
                    LegioException.class, () -> d.datasets().fromMap("prices").countRecoverable("new"));
            assertThrows(LegioException.class, () -> d.datasets().job(job.id()));
            assertEquals("3", b.map("prices").get("apple"));
            sim.heal();
            sim.awaitMembers(3, a, b, d);
            assertEquals(
                    1L,
                    sim.result(
                            d.datasets()
                                    .fromMap("prices")
                                    .countRecoverable("invoice")
                                    .result(),
                            WITHIN));
            assertEquals(2L, d.datasets().job(job.id()).orElseThrow().mandate());
        });
    }

    @Test
    void waitsForALateWorkerAndTheExactPlan() {
        Seeds.check(
                builder -> ROLES.apply(builder)
                        .nodes(config -> config.partitionCount(7).cpVoters("A", "B", "C")),
                sim -> {
                    var a = sim.start();
                    var b = sim.start();
                    var c = sim.start();
                    ready(sim, a, b, c);
                    var job = c.datasets().range(1, 4, 3).collectRecoverable("range");
                    c.crash();
                    sim.awaitMembers(2, a, b);
                    var maps = a.node().maps();
                    String plans = "__legio.service:dataset/plans";
                    var plan = maps.entries(plans).getFirst();
                    maps.invoke(
                            plans,
                            plan.key(),
                            new MapOperation.Set(a.node().serializer().toBytes(new byte[] {1}), 0));
                    var d = sim.start();
                    sim.awaitMembers(3, a, b, d);
                    sim.runFor(Duration.ofSeconds(12));
                    assertTrue(d.datasets().job(job.id()).isEmpty());
                    assertTrue(maps.entries("__legio.service:dataset/results").isEmpty());
                    maps.invoke(plans, plan.key(), new MapOperation.Set(plan.value(), 0));
                    sim.runFor(Duration.ofSeconds(5));
                    assertEquals(
                            DatasetJob.Status.SUCCEEDED,
                            d.datasets().job(job.id()).orElseThrow().status());
                    assertEquals(2L, d.datasets().job(job.id()).orElseThrow().mandate());
                    assertEquals(
                            List.of(1L, 2L, 3L),
                            sim.result(
                                    d.datasets()
                                            .range(1, 4, 3)
                                            .collectRecoverable("range")
                                            .result(),
                                    WITHIN));
                });
    }

    @Test
    void cancelledObserverAndDiscardedAttemptsCannotDestroyTheCommittedResult() {
        Seeds.check(ROLES, sim -> {
            var a = sim.start();
            var b = sim.start();
            var c = sim.start();
            var d = sim.start();
            ready(sim, a, b, c, d);
            var job = c.datasets().range(0, 5, 3).countRecoverable("range");
            job.result().cancel(true);
            var other = d.datasets().range(0, 5, 3).countRecoverable("range");
            assertEquals(5L, sim.result(other.result(), WITHIN));
            var maps = a.node().maps();
            var format = a.node().serializer();
            String chunks = "__legio.service:dataset/results";
            int size = maps.entries(chunks).size();
            var orphan = format.toBytes(job.id() + "/0/123/0");
            maps.invoke(chunks, orphan, new MapOperation.Set(format.toBytes(new byte[] {1}), 0));
            assertEquals(size + 1, maps.entries(chunks).size());
            sim.runFor(Duration.ofSeconds(70));
            assertEquals(size, maps.entries(chunks).size());
            assertEquals(
                    5L,
                    sim.result(
                            c.datasets()
                                    .range(0, 5, 3)
                                    .countRecoverable("range")
                                    .result(),
                            WITHIN));
            assertEquals(1L, c.datasets().job(job.id()).orElseThrow().mandate());
        });
    }

    private static CompletableFuture<Dataset.CountJob> submit(SimNode member, String key, long upper) {
        var response = new CompletableFuture<Dataset.CountJob>();
        member.run("submit", () -> {
            try {
                response.complete(member.datasets().range(0, upper, 3).countRecoverable(key));
            } catch (RuntimeException error) {
                response.completeExceptionally(error);
            }
        });
        return response;
    }

    @Test
    void concurrentSubmissionsAgreeOnOnePlanAndReplayTheSameOutcome() {
        Seeds.check(ROLES, sim -> {
            var a = sim.start();
            var b = sim.start();
            var c = sim.start();
            var d = sim.start();
            ready(sim, a, b, c, d);
            var first = submit(c, "same", 80);
            var second = submit(d, "same", 80);
            var one = sim.result(first, WITHIN);
            var two = sim.result(second, WITHIN);
            assertEquals(one.id(), two.id());
            assertEquals(80L, sim.result(one.result(), WITHIN));
            assertEquals(80L, sim.result(two.result(), WITHIN));
            assertEquals(1L, c.datasets().job(one.id()).orElseThrow().mandate());

            var left = submit(c, "different", 90);
            var right = submit(d, "different", 91);
            sim.await("responses", () -> left.isDone() && right.isDone(), WITHIN);
            assertNotEquals(left.isCompletedExceptionally(), right.isCompletedExceptionally());
            var loser = left.isCompletedExceptionally() ? left : right;
            var winner = left.isCompletedExceptionally() ? right : left;
            var conflict = assertThrows(CompletionException.class, loser::join);
            assertInstanceOf(IllegalArgumentException.class, conflict.getCause());
            assertEquals(winner == left ? 90L : 91L, sim.result(winner.join().result(), WITHIN));
            assertEquals(2, c.datasets().jobs().size());
            sim.runFor(Duration.ofSeconds(65));
            assertEquals(
                    2, a.node().maps().entries("__legio.service:dataset/plans").size());
        });
    }

    @Test
    void invalidVoterSetsAreRejected() {
        assertThrows(
                IllegalArgumentException.class,
                () -> io.fginc.legio.LegioConfig.builder().cpVoters("A", "B"));
        assertThrows(
                IllegalArgumentException.class,
                () -> io.fginc.legio.LegioConfig.builder().cpVoters("A", "B", "A"));
    }

    @Test
    void noImplicitDowngradeToAnOrdinaryJob() {
        Seeds.check(sim -> {
            var a = sim.start();
            assertThrows(
                    LegioException.class, () -> a.datasets().fromMap("prices").countRecoverable("invoice"));
            assertTrue(a.datasets().jobs().isEmpty());
            assertTrue(a.node().maps().entries("__legio.service:dataset/plans").isEmpty());
        });
    }
}
