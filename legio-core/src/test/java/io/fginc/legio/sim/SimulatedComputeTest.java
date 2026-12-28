package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.PartitionMapper;
import io.fginc.legio.api.LegioException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** The cluster executor on simulated nodes, over many seeds ({@link Seeds}). */
class SimulatedComputeTest {

    private static final int ENTRIES = 300;
    private static final long SUM = (long) ENTRIES * (ENTRIES - 1) / 2;

    /**
     * A node crashes at an instant drawn from the seed within the run itself: while the sub-tasks
     * are placed, computed, or answered by some members but not all. Every partition is still
     * counted exactly once.
     *
     * <p>How long a run lasts depends on the seed (latencies, scheduling), from under 1 ms to over
     * 3 ms of virtual time. A rehearsal on a second simulation of the same seed, which is
     * deterministic, measures it first; the crash instant is then drawn below that length, so that it
     * falls during the run whatever a change to the compute service does to its length.
     */
    @Test
    void mapReduceCountsEveryPartitionOnceWhileANodeCrashes() {
        AtomicInteger crashedMidRun = new AtomicInteger();
        Seeds.check(sim -> {
            long length;
            try (Simulation rehearsal = Simulation.builder(sim.seed()).build()) {
                MapReduce run = MapReduce.start(rehearsal);
                rehearsal.await("rehearsal done", run.total()::isDone, Duration.ofMinutes(2));
                length = rehearsal.scheduler().elapsed().toNanos() - run.startedAt();
            }

            MapReduce run = MapReduce.start(sim);
            sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, length)));
            if (!run.total().isDone()) {
                crashedMidRun.incrementAndGet();
            }
            run.c().crash();

            sim.await("map/reduce done", run.total()::isDone, Duration.ofMinutes(2));
            long[] result = run.total().join();
            assertEquals(ENTRIES, result[0], "entries counted");
            assertEquals(SUM, result[1], "sum");
        });
        int seeds = Seeds.count();
        assertEquals(seeds, crashedMidRun.get(), "seeds whose crash fell during the run");
    }

    /** Three members, {@value #ENTRIES} numbers, and a count-and-sum map/reduce called on the first. */
    private record MapReduce(SimNode c, CompletableFuture<long[]> total, long startedAt) {
        static MapReduce start(Simulation sim) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            Map<Integer, Integer> numbers = a.map("numbers");
            for (int i = 0; i < ENTRIES; i++) {
                numbers.put(i, i);
            }
            PartitionMapper<Integer, Integer, long[]> countAndSum =
                    entries -> entries.map(e -> new long[] {1, e.getValue()}).reduce(new long[] {0, 0}, (x, y) ->
                            new long[] {x[0] + y[0], x[1] + y[1]});
            long startedAt = sim.scheduler().elapsed().toNanos();
            CompletableFuture<long[]> total =
                    a.executor().aggregate("numbers", countAndSum, (x, y) -> new long[] {x[0] + y[0], x[1] + y[1]});
            return new MapReduce(c, total, startedAt);
        }
    }

    @Test
    void aKeyOwnerWithoutComputeNeverFallsBackToAnotherWorker() {
        Duration timeout = Duration.ofSeconds(2);
        try (var sim = Simulation.builder(1)
                .nodes(n -> n.operationTimeout(timeout))
                .node("node-1", n -> n.computeWorker(false))
                .node("node-2", n -> n.liteMember(true))
                .build()) {
            SimNode owner = sim.start();
            SimNode worker = sim.start();
            sim.awaitMembers(2, owner, worker);
            var executor = worker.executor();
            assertEquals(worker.member(), sim.result(executor.submit(ctx -> ctx.member()), timeout));

            var pinned = executor.submitToMember(owner.member(), ctx -> ctx.member());
            sim.await("pinned rejection", pinned::isDone, Duration.ofMillis(500));
            var rejection = assertThrows(CompletionException.class, pinned::join);
            assertTrue(rejection.getCause().getMessage().contains("not a compute worker"));

            var task = executor.submitToKeyOwner("m", "key", ctx -> ctx.member());
            sim.runFor(Duration.ofSeconds(1));
            assertFalse(task.isDone());
            sim.await("placement timeout", task::isDone, timeout);
            var failure = assertThrows(CompletionException.class, task::join);
            assertInstanceOf(LegioException.class, failure.getCause());
        }
    }

    /** A key-owner task whose member crashes before answering runs again on the key's new owner. */
    @Test
    void aTaskRunsAgainWhenItsMemberCrashes() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);

            // A key owned by another member than the caller: asked once, then crashed with the task on its way.
            String key = null;
            Member owner = a.member();
            for (int i = 0; owner.equals(a.member()); i++) {
                key = "key-" + (sim.seed() + i);
                CompletableFuture<Member> found = a.executor().submitToKeyOwner("m", key, ctx -> ctx.member());
                sim.await("owner found", found::isDone, Duration.ofMinutes(1));
                owner = found.join();
            }
            SimNode victim = owner.equals(b.member()) ? b : c;
            a.<String, String>map("m").put(key, "value");
            String k = key;
            CompletableFuture<String> read = a.executor()
                    .submitToKeyOwner(
                            "m",
                            key,
                            ctx -> ctx.member().uuid() + "="
                                    + ctx.<String, String>map("m").get(k));
            victim.crash();

            sim.await("task done", read::isDone, Duration.ofMinutes(2));
            SimNode survivor = victim == b ? c : b;
            String[] ran = read.join().split("=");
            assertNotEquals(victim.member().uuid(), ran[0], "ran again elsewhere");
            assertTrue(ran[0].equals(a.member().uuid())
                    || ran[0].equals(survivor.member().uuid()));
            assertEquals("value", ran[1], "read on the new owner, which held the backup");
        });
    }

    /**
     * A mapper wrapped by {@code applications().mapper} runs in its application on every partition's
     * primary; an unknown application fails the run with its name.
     */
    @Test
    void aDeployedMapperRunsInItsApplicationOnEveryPrimary() {
        try (var sim = Simulation.builder(11).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            Map<Integer, Integer> numbers = a.map("numbers");
            for (int i = 0; i < ENTRIES; i++) {
                numbers.put(i, i);
            }
            assertTrue(a.applications().deploy("sums-v1", Map.of("sums.Marker", new byte[] {(byte) 0xCA})));
            PartitionMapper<Integer, Integer, Long> sum =
                    entries -> entries.mapToLong(Map.Entry::getValue).sum();

            CompletableFuture<Long> total =
                    b.executor().aggregate("numbers", b.applications().mapper("sums-v1", sum), Long::sum);
            sim.await("map/reduce done", total::isDone, Duration.ofMinutes(1));
            assertEquals(SUM, total.join());

            CompletableFuture<Long> unknown =
                    a.executor().aggregate("numbers", a.applications().mapper("missing", sum), Long::sum);
            sim.await("map/reduce failed", unknown::isDone, Duration.ofMinutes(1));
            Throwable error =
                    assertThrows(CompletionException.class, unknown::join).getCause();
            assertInstanceOf(LegioException.class, error);
            assertTrue(error.getMessage().contains("missing"), error.getMessage());
        }
    }

    /** Applications may ship classes of any package but java.* and the core's own packages. */
    @Test
    void anApplicationCannotRedefineTheCore() {
        try (var sim = Simulation.builder(12).build()) {
            SimNode a = sim.start();
            byte[] bytes = {(byte) 0xCA};
            for (String reserved : new String[] {
                "java.lang.Thing",
                "io.fginc.legio.Mandatum",
                "io.fginc.legio.spi.Codec",
                "io.fginc.legio.internal.node.Node",
                "io.fginc.legio.LegioNode$Inner",
                "io.fginc.legio.api.Legio",
                "io.fginc.legio.api.nested.Codec"
            }) {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> a.applications().deploy("bad-" + reserved, Map.of(reserved, bytes)),
                        reserved);
            }
            assertTrue(a.applications().deploy("console-v1", Map.of("io.fginc.legio.console.Task", bytes)));
        }
    }
}
