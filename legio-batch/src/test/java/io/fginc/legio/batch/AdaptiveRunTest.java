package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.compute.protocol.ComputeScheduling;
import io.fginc.legio.compute.protocol.WorkerCapacity;
import io.fginc.legio.engine.Compute;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class AdaptiveRunTest {
    private static final Member SLOW = new Member("slow", "127.0.0.1", 5001, false);
    private static final Member FAST = new Member("fast", "127.0.0.1", 5002, false);
    private static final String CLUSTER = UUID.randomUUID().toString();
    private static final CountDownLatch OCCUPIED = new CountDownLatch(1);
    private static final CountDownLatch RELEASE = new CountDownLatch(1);
    private static final Map<String, CountDownLatch> BLOCKERS = new ConcurrentHashMap<>();
    private static final Map<String, CountDownLatch> RELEASES = new ConcurrentHashMap<>();
    private static LegioNode node;

    @BeforeAll
    static void start() {
        node = LegioNode.start(config().build());
    }

    private static LegioConfig.Builder config() {
        return LegioConfig.builder()
                .service(ClusterExecutor.SERVICE)
                .clusterName(CLUSTER)
                .taskConcurrency(1)
                .port(TestPorts.one())
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
    }

    @AfterAll
    static void stop() {
        node.close();
    }

    @Test
    void skipsAnOccupiedRemoteWorkerAndReusesItWhenFree() throws Exception {
        try (var remote = LegioNode.start(
                config().seeds("127.0.0.1:" + node.localMember().port()).build())) {
            var directory = node.serviceDirectory();
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (directory.targets(Compute.WORKER).size() < 2
                    || remote.serviceDirectory().targets(Compute.WORKER).size() < 2) {
                if (System.nanoTime() > until) fail("workers not advertised");
                Thread.sleep(20);
            }
            var target = directory.targets(Compute.WORKER).stream()
                    .filter(t -> t.uuid().equals(remote.localMember().uuid()))
                    .findFirst()
                    .orElseThrow();
            var blocker = remote.executor().submitToMember(remote.localMember(), context -> {
                OCCUPIED.countDown();
                RELEASE.await();
                return true;
            });
            var credits = new Batch.Credits(2, 1000000, 100000);
            var results = new ArrayList<Long>();
            var batch = new Batch<>(0, 64, i -> i);
            try {
                assertTrue(OCCUPIED.await(5, TimeUnit.SECONDS));
                assertFalse(WorkerCapacity.available(
                                directory, target, node.localMember().uuid())
                        .get(5, TimeUnit.SECONDS));
                batch.run(node, credits, result -> results.add(result.index()));
                assertEquals(LongStream.range(0, 64).boxed().toList(), results);
            } finally {
                RELEASE.countDown();
            }
            assertTrue(blocker.get(5, TimeUnit.SECONDS));
            while (!WorkerCapacity.available(
                            directory, target, node.localMember().uuid())
                    .get(5, TimeUnit.SECONDS)) {
                if (System.nanoTime() > until) fail("no slot after release");
                Thread.sleep(10);
            }
            results.clear();
            batch.run(node, credits, result -> results.add(result.index()));
            assertEquals(LongStream.range(0, 64).boxed().toList(), results);
            assertTrue(node.executor().activity(remote.localMember()).get().stream()
                    .anyMatch(task -> task.kind().equals("BATCH")));
        }
    }

    @Test
    void anotherWorkerTakesOverWhenTheQuotaOfTheCallerIsUsedUp() throws Exception {
        var policy = new ComputeScheduling(
                Map.of(node.localMember().uuid(), "simulation"),
                Map.of("simulation", new ComputeScheduling.Limit(0, 1)),
                1);
        var busy = new CountDownLatch(1);
        BLOCKERS.put(CLUSTER, busy);
        var release = new CountDownLatch(1);
        RELEASES.put(CLUSTER, release);
        try (var remote = LegioNode.start(config().taskConcurrency(4)
                .option(ComputeScheduling.POLICY, policy)
                .seeds("127.0.0.1:" + node.localMember().port())
                .build())) {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (node.serviceDirectory().targets(Compute.WORKER).size() < 2) {
                if (System.nanoTime() > until) fail("workers not advertised");
                Thread.sleep(20);
            }
            var blocker = node.executor().submitToMember(remote.localMember(), context -> {
                BLOCKERS.get(CLUSTER).countDown();
                return RELEASES.get(CLUSTER).await(20, TimeUnit.SECONDS);
            });
            try {
                assertTrue(busy.await(5, TimeUnit.SECONDS));
                var results = new ArrayList<Long>();
                new Batch<>(0, 64, i -> i)
                        .run(node, new Batch.Credits(4, 1000000, 100000), result -> results.add(result.index()));
                assertEquals(LongStream.range(0, 64).boxed().toList(), results);
                assertFalse(blocker.isDone(), "the batch waited for the slot of its own quota");
            } finally {
                release.countDown();
            }
            assertTrue(blocker.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void retriesWhenNoWorkerInitiallyHasCredit() throws Exception {
        var local = MemberContext.of(node);
        var probes = new java.util.concurrent.atomic.AtomicInteger();
        var run = new AdaptiveRun<Long>(
                local.engine(Compute.class),
                local,
                local.clock()::nanos,
                List.of(node.localMember()),
                worker -> CompletableFuture.completedFuture(probes.incrementAndGet() > 1));
        var results = new ArrayList<Long>();
        run.run(new Batch<>(0, 1, i -> i), new Batch.Credits(1, 200000, 100000), result -> results.add(result.index()));
        assertEquals(2, probes.get());
        assertEquals(List.of(0L), results);
    }

    @Test
    void rejectsImpossibleLimits() {
        assertThrows(IllegalArgumentException.class, () -> new Batch.Credits(0, 100, 1));
        assertThrows(IllegalArgumentException.class, () -> new Batch.Credits(1, 100, 0));
        assertThrows(IllegalArgumentException.class, () -> new Batch.Credits(1, 100, 100));
    }

    @Test
    void seededDrawsStayInIndexOrderWhenTheFirstPacketFinishesLast() throws Exception {
        var seed = new SimulationSeed(2026);
        var batch = new Batch<>(37, 3054, index -> new SplittableRandom(seed.forIndex(index)).nextLong());
        var credits = new Batch.Credits(6, 1000000, 100000);
        var local = MemberContext.of(node);
        var workers = new ArrayList<Member>();
        workers.add(SLOW);
        for (int count : new int[] {1, 3, 5}) {
            while (workers.size() < count) {
                int i = workers.size();
                workers.add(new Member("worker-" + i, "127.0.0.1", 5001 + i, false));
            }
            var engine = new Script();
            var run = new AdaptiveRun<Long>(
                    engine, local, () -> engine.now, workers, member -> CompletableFuture.completedFuture(true));
            run.run(batch, credits, result -> {
                long index = batch.fromInclusive() + engine.delivered.size();
                long expected = new SplittableRandom(seed.forIndex(index)).nextLong();
                assertEquals(new Batch.Value<>(index, expected), result);
                engine.delivered.add(result.index());
            });
            assertEquals(batch.toExclusive() - batch.fromInclusive(), engine.delivered.size());
            assertTrue(engine.beforeFirstDelivery.containsAll(workers));
        }
    }

    @Test
    void idleWorkerTakesItsOwnRangeBeforeStealingAndHonorsTheBoundary() throws Exception {
        var engine = new Script();
        var starts = new ArrayList<Long>();
        var run = new AdaptiveRun<Long>(
                engine, MemberContext.of(node), () -> engine.now, List.of(FAST, SLOW), engine::capacity);
        run.placement(index -> {
            starts.add(index);
            return index < 49 ? new Batch.Placement(SLOW, 49) : new Batch.Placement(FAST, Long.MAX_VALUE);
        });
        run.run(new Batch<>(37, 57, i -> i), new Batch.Credits(3, 1000000, 100000), result -> {
            assertEquals(new Batch.Value<>(result.index(), result.index()), result);
            engine.delivered.add(result.index());
        });
        assertEquals(List.of(37L, 49L), starts);
        assertEquals(List.of(SLOW, FAST, FAST), engine.beforeFirstDelivery);
        assertEquals(List.of(8), engine.slowSizes);
        assertEquals(List.of(8, 4), engine.fastSizes);
        assertEquals(LongStream.range(37, 57).boxed().toList(), engine.delivered);
    }

    @Test
    void eachWorkerComputesItsOwnRangesWhenTheyAlternate() throws Exception {
        for (var credits : List.of(new Batch.Credits(3, 1000000, 100000), new Batch.Credits(8, 310000, 100000))) {
            var engine = new Script();
            var run = new AdaptiveRun<Long>(
                    engine, MemberContext.of(node), () -> engine.now, List.of(FAST, SLOW), engine::capacity);
            run.placement(index -> new Batch.Placement(index / 8 % 2 == 0 ? SLOW : FAST, (index / 8 + 1) * 8));
            run.run(new Batch<>(0, 320, i -> i), credits, result -> engine.delivered.add(result.index()));
            assertEquals(LongStream.range(0, 320).boxed().toList(), engine.delivered);
            // Only the first packet of the slow worker is held back. The other one takes over once credits run out.
            long local = engine.submitted.stream()
                    .filter(packet -> packet.member.equals(packet.index / 8 % 2 == 0 ? SLOW : FAST))
                    .count();
            assertTrue(local * 10 >= engine.submitted.size() * 9L, local + " of " + engine.submitted.size());
        }
    }

    @Test
    void packetsComputedAheadNeverTakeTheCreditsOfTheFirstOne() throws Exception {
        // The owner of the first range refuses every packet, the other worker only owns later ones.
        for (var credits : List.of(
                new Batch.Credits(1, 1000000, 100000),
                new Batch.Credits(2, 1000000, 100000),
                new Batch.Credits(10, 150000, 100000),
                new Batch.Credits(10, 250000, 100000))) {
            var engine = new Script();
            var run = new AdaptiveRun<Long>(
                    engine,
                    MemberContext.of(node),
                    () -> engine.now,
                    List.of(SLOW, FAST),
                    member -> CompletableFuture.completedFuture(member.equals(FAST)));
            run.placement(index -> index < 100 ? new Batch.Placement(SLOW, 100) : new Batch.Placement(FAST, 200));
            run.run(new Batch<>(0, 200, i -> i), credits, result -> engine.delivered.add(result.index()));
            assertEquals(LongStream.range(0, 200).boxed().toList(), engine.delivered);
        }
    }

    @Test
    void aRangeTooFarAheadForTheCreditsDoesNotHoldBackTheFirstOne() throws Exception {
        var engine = new Script();
        var run = new AdaptiveRun<Long>(
                engine, MemberContext.of(node), () -> engine.now, List.of(SLOW, FAST), engine::capacity);
        run.placement(index -> index < 1000 ? new Batch.Placement(SLOW, 1000) : new Batch.Placement(FAST, 2000));
        run.run(
                new Batch<>(0, 2000, i -> i),
                new Batch.Credits(4, 1000000, 100000),
                result -> engine.delivered.add(result.index()));
        assertEquals(LongStream.range(0, 2000).boxed().toList(), engine.delivered);
        // The free worker helps with the first range, the only one that can be delivered soon.
        assertEquals(new Sent(FAST, 8), engine.submitted.get(1));
    }

    @Test
    void placementIsReadOncePerRangeAndOnlyAsFarAsTheCreditsReach() throws Exception {
        var engine = new Script();
        var starts = new ArrayList<Long>();
        var ahead = new ArrayList<Long>();
        var run = new AdaptiveRun<Long>(
                engine, MemberContext.of(node), () -> engine.now, List.of(FAST), engine::capacity);
        run.placement(index -> {
            starts.add(index);
            ahead.add(index - engine.delivered.size());
            return new Batch.Placement(SLOW, index + 4);
        });
        run.run(
                new Batch<>(0, 80, i -> i),
                new Batch.Credits(3, 1000000, 100000),
                result -> engine.delivered.add(result.index()));
        assertEquals(LongStream.range(0, 20).map(i -> i * 4).boxed().toList(), starts);
        assertTrue(ahead.stream().allMatch(distance -> distance <= 5 * 4), ahead::toString);
    }

    @Test
    void saturatedOwnerYieldsToItsHostBeforeRemoteWorkers() throws Exception {
        var remote = new Member("remote", "other", 5003, false);
        var engine = new Script();
        engine.skipFirst = true;
        var run = new AdaptiveRun<Long>(
                engine, MemberContext.of(node), () -> engine.now, List.of(remote, FAST, SLOW), engine::capacity);
        run.placement(index -> new Batch.Placement(SLOW, Long.MAX_VALUE));
        run.run(
                new Batch<>(Long.MAX_VALUE - 3, Long.MAX_VALUE, i -> i),
                new Batch.Credits(1, 1000000, 100000),
                result -> engine.delivered.add(result.index()));
        assertEquals(List.of(SLOW, FAST), engine.probes);
        assertEquals(List.of(FAST), engine.beforeFirstDelivery);
        assertEquals(3, engine.delivered.size());
    }

    @Test
    void invalidPlacementCancelsTheOutstandingPacket() {
        var engine = new Script();
        var run = new AdaptiveRun<Long>(
                engine, MemberContext.of(node), () -> engine.now, List.of(SLOW, FAST), engine::capacity);
        run.placement(index -> new Batch.Placement(SLOW, 8));
        var batch = new Batch<>(0, 16, i -> i);
        var credits = new Batch.Credits(2, 1000000, 100000);
        assertThrows(IllegalArgumentException.class, () -> run.run(batch, credits, result -> fail()));
        assertTrue(engine.first.isCancelled());
    }

    @Test
    void fastMemberCanContinueButBufferedPacketsStillConsumeCredit() throws Exception {
        var engine = new Script();
        engine.run(new Batch.Credits(3, 1000000, 100000));
        assertEquals(List.of(SLOW, FAST, FAST), engine.beforeFirstDelivery);
        assertEquals(List.of(8, 16), engine.fastSizes.subList(0, 2));
        assertEquals(List.of(8, 2), engine.slowSizes.subList(0, 2));
    }

    @Test
    void byteCreditCanBeTighterThanThePacketCount() throws Exception {
        var engine = new Script();
        engine.run(new Batch.Credits(10, 250000, 100000));
        assertEquals(List.of(SLOW, FAST), engine.beforeFirstDelivery);
    }

    @Test
    void saturatedMemberIsSkippedAndCanRejoin() throws Exception {
        var engine = new Script();
        engine.skipFirst = true;
        engine.run(new Batch.Credits(1, 1000000, 100000));
        assertEquals(List.of(FAST), engine.beforeFirstDelivery);
        assertFalse(engine.slowSizes.isEmpty());
    }

    @Test
    void failedSiblingCancelsTheOutstandingPacket() {
        var engine = new Script();
        engine.failFastMember = true;
        assertThrows(ExecutionException.class, () -> engine.run(new Batch.Credits(2, 1000000, 100000)));
        assertTrue(engine.first.isCancelled());
    }

    @Test
    void estimateTracksRedistributionAndExcludesReaderPauses() throws Exception {
        var engine = new Script();
        var run = new AdaptiveRun<Long>(
                engine, MemberContext.of(node), () -> engine.now, List.of(FAST), engine::capacity);
        var batch = new Batch<Long>(17, 49, i -> i);
        run.placement(i -> new Batch.Placement(SLOW, i + 8));
        var credits = new Batch.Credits(1, 200000, 100000);
        try (var cursor = new BatchCursor<>(batch, credits, 8, run)) {
            assertTrue(cursor.estimatedRemaining().isEmpty());
            cursor.nextPage();
            assertEquals(Duration.ofMillis(3), cursor.estimatedRemaining().orElseThrow());
            engine.now += 5000000000L;
            engine.packetNanos = 3000000;
            cursor.nextPage();
            assertEquals(Duration.ofMillis(4), cursor.estimatedRemaining().orElseThrow());
            long start = engine.now;
            cursor.nextPage();
            // 7 ms of reading for 24 indices, 8 left
            assertEquals(Duration.ofNanos(2333334), cursor.estimatedRemaining().orElseThrow());
            cursor.nextPage();
            assertEquals(6000000L, engine.now - start);
            assertEquals(Duration.ZERO, cursor.estimatedRemaining().orElseThrow());
        }
    }

    private record Sent(Member member, long index) {}

    // Complete every later packet before the first. Advance time only at controlled points.
    private static final class Script implements Compute {
        final List<Member> beforeFirstDelivery = new ArrayList<>();
        final List<Integer> fastSizes = new ArrayList<>();
        final List<Integer> slowSizes = new ArrayList<>();
        final CompletableFuture<byte[]> first = new CompletableFuture<>();
        final List<Long> delivered = new ArrayList<>();
        final List<Sent> submitted = new ArrayList<>();
        byte[] withheld;
        long now;
        long packetNanos = 1000000;
        boolean skipFirst;
        boolean failFastMember;

        final List<Member> probes = new ArrayList<>();

        CompletableFuture<Boolean> capacity(Member member) {
            probes.add(member);
            boolean accept = !skipFirst;
            skipFirst = false;
            return CompletableFuture.completedFuture(accept);
        }

        void run(Batch.Credits credits) throws Exception {
            var local = MemberContext.of(node);
            var run = new AdaptiveRun<Long>(this, local, () -> now, List.of(SLOW, FAST), this::capacity);
            run.run(new Batch<>(0, 150, i -> i), credits, result -> delivered.add(result.index()));
            assertEquals(LongStream.range(0, 150).boxed().toList(), delivered);
        }

        @Override
        public CompletableFuture<byte[]> submit(Member member, byte[] task, Context context) {
            if (delivered.isEmpty()) beforeFirstDelivery.add(member);
            try {
                var local = MemberContext.of(node);
                byte[] bytes = ((MemberContext.BinaryTask) local.decodeTask(task)).call(node);
                var results = (List<?>) local.serializer().fromBytes(bytes);
                int count = results.size();
                submitted.add(new Sent(member, ((Batch.Result<?>) results.getFirst()).index()));
                (member.equals(SLOW) ? slowSizes : fastSizes).add(count);
                if (member.equals(SLOW) && withheld == null) {
                    withheld = bytes;
                    return first;
                }
                if (failFastMember) return CompletableFuture.failedFuture(new IllegalStateException("worker stopped"));
                now += packetNanos;
                return CompletableFuture.completedFuture(bytes);
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        }

        @Override
        public <R> R await(CompletableFuture<R> future) throws InterruptedException, ExecutionException {
            if (!future.isDone()) {
                now = 1000000000;
                assertTrue(first.complete(withheld));
                assertTrue(future.isDone());
            }
            return future.get();
        }

        @Override
        public <R> CompletableFuture<R> local(Callable<R> task) {
            throw new AssertionError();
        }
    }
}
