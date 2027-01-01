package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.MemberContext;
import io.fginc.legio.Redundancy;
import io.fginc.legio.internal.data.DataMessages.Backup;
import io.fginc.legio.internal.data.DataMessages.MapRequest;
import io.fginc.legio.stream.CheckpointService;
import io.fginc.legio.stream.Checkpoints;
import io.fginc.legio.stream.SnapshotWriter;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.SubtaskId;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * The stream checkpoints ({@link CheckpointService}) on simulated nodes, with fake subtasks in place
 * of the stream runtime: each source counts, injects the barriers it is given and acknowledges with
 * its count; the sink it feeds acknowledges the same checkpoint with the count it received. A
 * consistent cut means both counts are equal in every checkpoint.
 */
class SimulatedCheckpointsTest {

    private static final Duration INTERVAL = Duration.ofMillis(300);

    private static final UnaryOperator<Simulation.Builder> CHECKPOINTS = b -> b.streamWorkers()
            .nodes(c -> c.option(StreamOptions.CHECKPOINT_INTERVAL, INTERVAL)
                    .option(StreamOptions.CHECKPOINT_TIMEOUT, Duration.ofSeconds(5)));

    /** Checkpoints complete one after the other; every member hears of each, in order; restore finds them. */
    @Test
    void checkpointsCompleteInOrderAndRestoreTheLastOne() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            FakeJob job = new FakeJob("job-" + sim.seed(), 3);
            List<Listened> listened = List.of(listen(a, job.id), listen(b, job.id), listen(c, job.id));
            call(sim, a, () -> {
                checkpoints(a).begin(job.id, job.subtasks());
                return null;
            });
            job.run(List.of(a, b, c));
            sim.await("5 checkpoints", () -> listened.stream().allMatch(l -> l.last() >= 5), Duration.ofMinutes(1));
            job.stop();

            for (Listened l : listened) {
                assertIncreasing(l.numbers);
            }
            Restored restored = job.restore(sim, b);
            assertTrue(restored.checkpoint >= 5, "restored " + restored.checkpoint);
            job.assertConsistent(restored);
            long states = a.node().maps().size(CheckpointService.STATES);
            assertTrue(states <= 2L * job.subtasks().size(), states + " snapshot pieces kept");
        });
    }

    /**
     * The member that triggers the checkpoints dies during one: the checkpoint in progress never
     * completes, the member that begins the job again goes on with higher numbers.
     */
    @Test
    void aCoordinatorDyingDuringACheckpointIsReplacedWithoutReusingANumber() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            FakeJob job = new FakeJob("job-" + sim.seed(), 2);
            Listened onB = listen(b, job.id);
            Listened onC = listen(c, job.id);
            call(sim, a, () -> {
                checkpoints(a).begin(job.id, job.subtasks());
                return null;
            });
            job.run(List.of(b, c));
            sim.await("2 checkpoints", () -> onB.last() >= 2, Duration.ofMinutes(1));
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 600)));
            a.crash();
            long injectedBefore = job.maxInjected();

            call(sim, b, () -> {
                checkpoints(b).begin(job.id, job.subtasks());
                return null;
            });
            SubtaskId first = job.subtasks().getFirst();
            Checkpoints.Restored recorded = call(sim, c, () -> checkpoints(c).restore(first));
            long completeBefore = recorded == null ? Checkpoints.NONE : recorded.checkpoint();
            sim.await(
                    "a checkpoint after the takeover",
                    () -> onB.last() > injectedBefore && onC.last() > injectedBefore,
                    Duration.ofMinutes(1));
            job.stop();

            assertIncreasing(onB.numbers);
            assertIncreasing(onC.numbers);
            for (List<Long> numbers : List.of(onB.numbers, onC.numbers)) {
                for (long n : numbers) {
                    assertTrue(
                            n <= completeBefore || n > injectedBefore,
                            "checkpoint " + n + " completed after its trigger died");
                }
            }
            job.assertConsistent(job.restore(sim, c));
        });
    }

    /**
     * A member running subtasks dies: the job begins again on the others from its last complete
     * checkpoint, every subtask from the state it had there, and goes on checkpointing.
     */
    @Test
    void aRestartedJobGoesOnFromItsLastCompleteCheckpoint() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            FakeJob job = new FakeJob("job-" + sim.seed(), 3);
            Listened onA = listen(a, job.id);
            call(sim, a, () -> {
                checkpoints(a).begin(job.id, job.subtasks());
                return null;
            });
            job.run(List.of(a, b, c));
            sim.await("2 checkpoints", () -> onA.last() >= 2, Duration.ofMinutes(1));
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 600)));
            c.crash();
            job.stop();

            call(sim, a, () -> {
                checkpoints(a).begin(job.id, job.subtasks());
                return null;
            });
            Restored restored = job.restore(sim, a);
            job.assertConsistent(restored);
            long from = restored.checkpoint;
            FakeJob again = job.restart(restored);
            again.run(List.of(a, b));
            sim.await("a checkpoint after the restart", () -> onA.last() > from + 1, Duration.ofMinutes(1));
            again.stop();
            assertIncreasing(onA.numbers);
            Restored later = again.restore(sim, b);
            again.assertConsistent(later);
            for (int i = 0; i < again.parallelism; i++) {
                assertTrue(
                        later.sources[i] >= restored.sources[i],
                        "source " + i + " went back from " + restored.sources[i] + " to " + later.sources[i]);
            }
        });
    }

    /**
     * A subtask of an earlier generation, still running where its stop was lost, acknowledges the
     * checkpoints of the new generation: none completes without the new generation's own subtasks,
     * and what it stored is never restored.
     */
    @Test
    void aSubtaskLeftBehindByARestartCannotCompleteACheckpoint() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            FakeJob first = new FakeJob("job-" + sim.seed(), 2);
            Listened onA = listen(a, first.id);
            call(sim, a, () -> {
                checkpoints(a).begin(first.id, first.subtasks());
                return null;
            });
            first.run(List.of(b, c));
            sim.await("2 checkpoints", () -> onA.last() >= 2, Duration.ofMinutes(1));
            first.stop();

            Restored restored = first.restore(sim, a);
            FakeJob second = first.next(restored);
            call(sim, a, () -> {
                checkpoints(a).begin(second.id, second.subtasks());
                return null;
            });
            long fencedBefore = fenced(a, b, c);
            long completeBefore = onA.last();
            // pair 1 of the first generation never got its stop; the second runs only pair 0 so far
            FakeJob behind = first.leftBehind(second);
            behind.run(c, 1);
            second.run(b, 0);
            sim.runFor(Duration.ofSeconds(3));
            assertEquals(completeBefore, onA.last(), "a checkpoint completed with a subtask left behind");
            assertTrue(fenced(a, b, c) > fencedBefore, "the subtask left behind acknowledged nothing");

            second.run(a, 1);
            sim.await(
                    "a checkpoint of the second generation", () -> onA.last() > completeBefore, Duration.ofMinutes(1));
            second.stop();
            behind.stop();
            Restored later = second.restore(sim, b);
            second.assertConsistent(later);
            assertTrue(later.checkpoint > completeBefore);
        });
    }

    /** A snapshot larger than a map entry is cut in pieces and put back together. */
    @Test
    void aLargeSnapshotIsStoredInPieces() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitStreamWorkers(2, a, b);
            String id = "big-" + sim.seed();
            SubtaskId only = new SubtaskId(id, 0, 0);
            Listened onA = listen(a, id);
            call(sim, a, () -> {
                checkpoints(a).begin(id, List.of(only));
                return null;
            });
            byte[] big = new byte[CheckpointServiceSizes.CHUNK * 2 + 1234];
            new java.util.Random(sim.seed()).nextBytes(big);
            assertNull(call(sim, b, () -> checkpoints(b).restore(only)));
            long[] injected = {Checkpoints.NONE};
            b.run("big source", () -> {
                try {
                    while (injected[0] == Checkpoints.NONE) {
                        long cp = checkpoints(b).barrier(only);
                        if (cp != Checkpoints.NONE) {
                            acknowledge(checkpoints(b), only, cp, big);
                            injected[0] = cp;
                        }
                        b.node().scheduler().sleep(Duration.ofMillis(10));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            sim.await(
                    "the checkpoint",
                    () -> injected[0] != Checkpoints.NONE && onA.last() == injected[0],
                    Duration.ofMinutes(1));
            Checkpoints.Restored restored = call(sim, a, () -> checkpoints(a).restore(only));
            assertNotNull(restored);
            assertEquals(injected[0], restored.checkpoint());
            assertArrayEquals(big, bytesOf(restored));
        });
    }

    /**
     * The member of a subtask dies in the middle of its snapshot, with pieces already stored: the
     * checkpoint never completes, and the job goes on from the whole snapshot of the one before.
     */
    @Test
    void aSnapshotCutByACrashLeavesThePreviousOneUsable() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            String id = "cut-" + sim.seed();
            SubtaskId first = new SubtaskId(id, 0, 0);
            Listened onA = listen(a, id);
            call(sim, a, () -> checkpoints(a).begin(id, List.of(first)));
            byte[] whole = new byte[CheckpointServiceSizes.CHUNK * 3 + 17];
            new java.util.Random(sim.seed()).nextBytes(whole);
            byte[] cut = new byte[CheckpointServiceSizes.CHUNK * 3 + 99];
            AtomicLong cutAt = new AtomicLong(Checkpoints.NONE);
            b.run("source", () -> {
                try {
                    acknowledge(checkpoints(b), first, awaitBarrier(b, first), whole);
                    long second = awaitBarrier(b, first);
                    checkpoints(b).snapshot(first, second, () -> true).write(cut);
                    cutAt.set(second);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
            sim.await("the second snapshot under way", () -> cutAt.get() != Checkpoints.NONE, Duration.ofMinutes(1));
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed(), 20)));
            long complete = onA.last();
            assertTrue(complete != Checkpoints.NONE && complete < cutAt.get());
            b.crash();

            SubtaskId next = first.inGeneration(2);
            Checkpoints.Start from = call(sim, a, () -> checkpoints(a).begin(id, List.of(next)));
            assertEquals(complete, from.checkpoint());
            byte[] read = call(sim, c, () -> bytesOf(checkpoints(c).restore(next, from)));
            assertArrayEquals(whole, read);
            c.run("source", () -> {
                try {
                    acknowledge(checkpoints(c), next, awaitBarrier(c, next), cut);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            sim.await("a checkpoint after the crash", () -> onA.last() > cutAt.get(), Duration.ofMinutes(1));
            assertArrayEquals(cut, call(sim, c, () -> bytesOf(checkpoints(c).restore(next))));
        });
    }

    /** A subtask slower than the checkpoint timeout stops writing once the next checkpoint has begun. */
    @Test
    void aSnapshotOfAnAbortedCheckpointIsDropped() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitStreamWorkers(2, a, b);
            String id = "slow-" + sim.seed();
            SubtaskId only = new SubtaskId(id, 0, 0);
            Listened onA = listen(a, id);
            call(sim, a, () -> checkpoints(a).begin(id, List.of(only)));
            AtomicLong next = new AtomicLong(Checkpoints.NONE);
            CompletableFuture<Integer> late = new CompletableFuture<>();
            b.run("slow source", () -> {
                try {
                    SnapshotWriter slow = checkpoints(b).snapshot(only, awaitBarrier(b, only), () -> true);
                    slow.write(new byte[CheckpointServiceSizes.CHUNK + 1]);
                    next.set(awaitBarrier(b, only));
                    slow.acknowledge().whenComplete((pieces, failure) -> {
                        if (failure == null) {
                            late.complete(pieces);
                        } else {
                            late.complete(null);
                        }
                    });
                    acknowledge(checkpoints(b), only, next.get(), new byte[] {1});
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
            assertNull(sim.result(late, Duration.ofMinutes(1)), "the aborted snapshot was stored whole");
            sim.await("the next checkpoint", () -> onA.last() != Checkpoints.NONE, Duration.ofMinutes(1));
            assertEquals(next.get(), onA.numbers().getFirst());
        });
    }

    private static long awaitBarrier(SimNode node, SubtaskId source) throws InterruptedException {
        while (true) {
            long checkpoint = checkpoints(node).barrier(source);
            if (checkpoint != Checkpoints.NONE) {
                return checkpoint;
            }
            node.node().scheduler().sleep(Duration.ofMillis(10));
        }
    }

    /**
     * The pieces of a large snapshot are written several at a time: 64 pieces take far less than 64
     * times the simulated time of one (written one after the other, they took about 64 times).
     */
    @Test
    void theSnapshotPiecesAreWrittenSeveralAtATime() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            byte[] one = new byte[1000];
            byte[] many = new byte[CheckpointServiceSizes.CHUNK * 64];

            // With the ordinary jitter, check the first wave directly. Before virtual time advances
            // no answer can arrive. Each piece sends one request to its primary, or (for a local
            // primary) one to its backup.
            SubtaskId first = new SubtaskId("pieces-" + sim.seed(), 0, 3);
            int[] sent = {0};
            Duration start = sim.scheduler().elapsed();
            sim.network().observeRequests(bytes -> {
                if (!start.equals(sim.scheduler().elapsed())) return;
                short type = ByteBuffer.wrap(bytes).getShort();
                if (type == MapRequest.TYPE.id() || type == Backup.TYPE.id()) sent[0]++;
            });
            call(sim, a, () -> timed(a, first, 1, many));
            sim.network().observeRequests(bytes -> {});
            assertEquals(8, sent[0], "pieces sent before any reply");

            // Compare costs with equal link latencies. Three unusually fast single writes can
            // otherwise make eight concurrent writers look serial (seed 50).
            sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
            long oneTook = 0;
            long manyTook = 0;
            for (int round = 0; round < 3; round++) {
                SubtaskId subtask = new SubtaskId("pieces-" + sim.seed(), 0, round);
                oneTook += call(sim, a, () -> timed(a, subtask, 1, one));
                manyTook += call(sim, a, () -> timed(a, subtask, 2, many));
            }
            assertTrue(oneTook > 0, "a write takes simulated time");
            assertTrue(
                    manyTook < 20 * oneTook,
                    "64 pieces took " + manyTook + " ms of simulated time, one piece " + oneTook + " ms");
        });
    }

    /** Simulated milliseconds until {@code state} is written and stored. */
    private static long timed(SimNode node, SubtaskId subtask, long checkpoint, byte[] state) {
        long start = node.node().clock().millis();
        try {
            int chunks = node.node().scheduler().await(acknowledge(checkpoints(node), subtask, checkpoint, state));
            assertEquals(Math.ceilDiv(state.length, CheckpointServiceSizes.CHUNK), chunks);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        return node.node().clock().millis() - start;
    }

    private static CompletableFuture<Integer> acknowledge(
            CheckpointService checkpoints, SubtaskId subtask, long checkpoint, byte[] state) {
        try {
            SnapshotWriter snapshot = checkpoints.snapshot(subtask, checkpoint, () -> true);
            snapshot.write(state);
            return snapshot.acknowledge();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static byte[] bytesOf(Checkpoints.Restored restored) {
        try (InputStream state = restored.state()) {
            return state.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // --- fakes --------------------------------------------------------------------------------

    /** Size of a piece, as the service cuts snapshots. */
    private static final class CheckpointServiceSizes {
        static final int CHUNK = 256 * 1024;
    }

    private static CheckpointService checkpoints(SimNode node) {
        return ((io.fginc.legio.stream.StreamService)
                        MemberContext.of(node.memberApi()).engine(io.fginc.legio.stream.api.StreamEngine.class))
                .checkpoints();
    }

    /** Acknowledgements turned away on {@code nodes}, where they were made or where they arrived. */
    private static long fenced(SimNode... nodes) {
        long n = 0;
        for (SimNode node : nodes) {
            n += checkpoints(node).fencedCount();
        }
        return n;
    }

    /** Runs {@code body} as a task of {@code node} and waits for its result. */
    private static <T> T call(Simulation sim, SimNode node, Supplier<T> body) {
        CompletableFuture<T> result = new CompletableFuture<>();
        node.run("test call", () -> {
            try {
                result.complete(body.get());
            } catch (RuntimeException | Error e) {
                result.completeExceptionally(e);
            }
        });
        return sim.result(result, Duration.ofMinutes(1));
    }

    /** The checkpoints a member was told of, in the order it was told. */
    private record Listened(List<Long> numbers) {
        long last() {
            return numbers.isEmpty() ? Checkpoints.NONE : numbers.getLast();
        }
    }

    private static Listened listen(SimNode node, String job) {
        Listened l = new Listened(new CopyOnWriteArrayList<>());
        checkpoints(node).onComplete(job, l.numbers::add);
        return l;
    }

    private static void assertIncreasing(List<Long> numbers) {
        for (int i = 1; i < numbers.size(); i++) {
            assertTrue(numbers.get(i) > numbers.get(i - 1), "not increasing: " + numbers);
        }
    }

    /** What every subtask restored. */
    private record Restored(long checkpoint, long[] sources, long[] sinks) {}

    /**
     * {@code parallelism} sources (operator 0) each feeding one sink (operator 1). A source counts
     * the elements it emitted; its sink, the elements it received, which are the same at a barrier.
     */
    private static final class FakeJob {
        final String id;
        final int parallelism;
        final long generation;
        final long[] start;
        /** (operator/index, checkpoint) → state acknowledged. */
        final Map<String, Long> acked;
        /** The generation whose barriers it takes: its own, unless it plays a subtask left behind. */
        final long barriersOf;

        volatile boolean stopped;

        FakeJob(String id, int parallelism) {
            this(id, parallelism, 1, new long[parallelism], new ConcurrentHashMap<>(), 1);
        }

        private FakeJob(
                String id, int parallelism, long generation, long[] start, Map<String, Long> acked, long barriersOf) {
            this.id = id;
            this.parallelism = parallelism;
            this.generation = generation;
            this.start = start;
            this.acked = acked;
            this.barriersOf = barriersOf;
        }

        List<SubtaskId> subtasks() {
            List<SubtaskId> all = new ArrayList<>();
            for (int i = 0; i < parallelism; i++) {
                all.add(new SubtaskId(id, 0, i, generation));
                all.add(new SubtaskId(id, 1, i, generation));
            }
            return all;
        }

        /** Starts each source and its sink on {@code nodes}, round robin. */
        void run(List<SimNode> nodes) {
            for (int i = 0; i < parallelism; i++) {
                run(nodes.get(i % nodes.size()), i);
            }
        }

        /** Starts source {@code i} and its sink on {@code node}. */
        void run(SimNode node, int i) {
            SubtaskId source = new SubtaskId(id, 0, i, generation);
            SubtaskId sink = new SubtaskId(id, 1, i, generation);
            long from = start[i];
            node.run("source " + i, () -> {
                CheckpointService checkpoints = checkpoints(node);
                long count = from;
                try {
                    while (!stopped) {
                        // a subtask left behind learns the numbers as if barriers reached it
                        long cp = checkpoints.barrier(source.inGeneration(barriersOf));
                        if (cp != Checkpoints.NONE) {
                            acked.put(0 + "/" + i + "@" + cp, count);
                            acknowledge(checkpoints, source, cp, bytes(count));
                            // the sink got every element sent before the barrier
                            acked.put(1 + "/" + i + "@" + cp, count);
                            acknowledge(checkpoints, sink, cp, bytes(count));
                        }
                        count++;
                        node.node().scheduler().sleep(Duration.ofMillis(7));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        void stop() {
            stopped = true;
        }

        /** A new run of the same job, from what it restored. */
        FakeJob restart(Restored restored) {
            return new FakeJob(id, parallelism, generation, restored.sources.clone(), acked, generation);
        }

        /** A new generation of the job, from what it restored. */
        FakeJob next(Restored restored) {
            return new FakeJob(id, parallelism, generation + 1, restored.sources.clone(), acked, generation + 1);
        }

        /**
         * This generation going on where its stop was lost, while {@code current} runs: it
         * acknowledges the checkpoints of {@code current} with states of its own, recorded apart.
         */
        FakeJob leftBehind(FakeJob current) {
            long[] far = new long[parallelism];
            java.util.Arrays.fill(far, 1_000_000);
            return new FakeJob(id, parallelism, generation, far, new ConcurrentHashMap<>(), current.generation);
        }

        long maxInjected() {
            return acked.keySet().stream()
                    .mapToLong(k -> Long.parseLong(k.substring(k.lastIndexOf('@') + 1)))
                    .max()
                    .orElse(Checkpoints.NONE);
        }

        /**
         * What the subtasks restore, read one after the other. A checkpoint the stopped job
         * acknowledged may still complete while they are read (its snapshots are written in the
         * background): then they are read again, as a coordinator would after {@code begin}.
         */
        Restored restore(Simulation sim, SimNode on) {
            for (int attempt = 1; attempt < 5; attempt++) {
                Restored read = restoreOnce(sim, on, false);
                if (read != null) {
                    return read;
                }
                sim.runFor(Duration.ofMillis(500));
            }
            return restoreOnce(sim, on, true);
        }

        /** The subtasks' snapshots, all of one checkpoint; {@code null} when not and not {@code strict}. */
        private Restored restoreOnce(Simulation sim, SimNode on, boolean strict) {
            long checkpoint = Checkpoints.NONE;
            long[] sources = new long[parallelism];
            long[] sinks = new long[parallelism];
            for (int i = 0; i < parallelism; i++) {
                for (int op = 0; op < 2; op++) {
                    SubtaskId s = new SubtaskId(id, op, i);
                    Checkpoints.Restored r = call(sim, on, () -> checkpoints(on).restore(s));
                    assertNotNull(r, "nothing to restore for " + s);
                    if (checkpoint == Checkpoints.NONE) {
                        checkpoint = r.checkpoint();
                    }
                    if (!strict && checkpoint != r.checkpoint()) {
                        return null;
                    }
                    assertEquals(checkpoint, r.checkpoint(), "subtasks restore different checkpoints");
                    long value = ByteBuffer.wrap(bytesOf(r)).getLong();
                    assertEquals(acked.get(op + "/" + i + "@" + r.checkpoint()), value, "state of " + s);
                    (op == 0 ? sources : sinks)[i] = value;
                }
            }
            return new Restored(checkpoint, sources, sinks);
        }

        void assertConsistent(Restored restored) {
            assertArrayEquals(restored.sources, restored.sinks, "sources and sinks restored different cuts");
            assertFalse(restored.checkpoint == Checkpoints.NONE);
        }

        private static byte[] bytes(long value) {
            return ByteBuffer.allocate(Long.BYTES).putLong(value).array();
        }
    }
}
