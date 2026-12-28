package io.fginc.legio.batch;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.ClusterJobs;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestCrash;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.batch.internal.BatchProvider;
import io.fginc.legio.operations.DetachedBatches;
import io.fginc.legio.operations.DetachedBatches.BatchAction;
import io.fginc.legio.operations.DetachedBatches.BatchView;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(120)
class CoordinatedBatchTest {
    private static final Batch.Credits CREDITS = new Batch.Credits(2, 1000000, 100000);

    private record Square() implements Batch.Function<Long> {
        @Override
        public Long apply(long index) {
            return index * index;
        }
    }

    /// Counts its calls and blocks from `blocked` on. The members of a test share this JVM.
    private record Gated(String run, long blocked) implements Batch.Function<Long> {
        private static final Map<String, CountDownLatch> GATES = new ConcurrentHashMap<>();
        private static final Map<String, Map<Long, Integer>> CALLS = new ConcurrentHashMap<>();
        private static final Map<String, AtomicInteger> WAITING = new ConcurrentHashMap<>();

        static Gated create(long blocked) {
            var gated = new Gated(UUID.randomUUID().toString(), blocked);
            GATES.put(gated.run, new CountDownLatch(1));
            CALLS.put(gated.run, new ConcurrentHashMap<>());
            WAITING.put(gated.run, new AtomicInteger());
            return gated;
        }

        void open() {
            GATES.get(run).countDown();
        }

        Map<Long, Integer> calls() {
            return new TreeMap<>(CALLS.get(run));
        }

        /// Calls blocked at the gate.
        int waiting() {
            return WAITING.get(run).get();
        }

        /// Calls of the indices below the gate: the first segment, committed before the second one starts.
        Map<Long, Integer> committed() {
            return new TreeMap<>(calls()).headMap(blocked);
        }

        @Override
        public Long apply(long index) throws InterruptedException {
            CALLS.get(run).merge(index, 1, Integer::sum);
            if (index >= blocked) {
                WAITING.get(run).incrementAndGet();
                try {
                    GATES.get(run).await();
                } finally {
                    WAITING.get(run).decrementAndGet();
                }
            }
            return index * index;
        }
    }

    private static void await(String what, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.call()) {
            if (System.nanoTime() > deadline) throw new AssertionError("Timed out waiting for " + what);
            Thread.sleep(20);
        }
    }

    private static void awaitMembers(List<LegioNode> nodes) throws Exception {
        await(
                nodes.size() + " members",
                () -> nodes.stream()
                        .allMatch(node -> node.isReady() && node.members().size() == nodes.size()));
    }

    private static BatchView pauseInSecondSegment(LegioNode node, Gated function) throws Exception {
        var batches = DetachedBatches.on(node);
        await("second segment", () -> function.calls().keySet().stream().anyMatch(i -> i >= function.blocked()));
        var paused = batches.controlBatch("job", batches.batch("job").revision(), BatchAction.PAUSE);
        assertEquals("PAUSED", paused.state());
        return paused;
    }

    /// The gate is open: a coordinator started by mistake would finish the batch within this delay.
    private static void assertStaysPaused(LegioNode node, Gated function) throws Exception {
        await("interrupted calls", () -> {
            var before = function.calls();
            Thread.sleep(200);
            return function.waiting() == 0 && before.equals(function.calls());
        });
        var calls = function.calls();
        function.open();
        Thread.sleep(2_000);
        assertEquals("PAUSED", DetachedBatches.on(node).batch("job").state());
        assertEquals(calls, function.calls());
    }

    private static void resumeAndCheck(LegioNode node, Gated function, long from, long to) throws Exception {
        var batches = DetachedBatches.on(node);
        var committed = function.committed();
        assertEquals(function.blocked() - from, committed.size());
        batches.controlBatch("job", batches.batch("job").revision(), BatchAction.RESUME);
        await("end of the batch", () -> node.jobs().status("job").state().terminal());
        var status = node.jobs().status("job");
        assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
        assertEquals(committed, function.committed(), "the committed segment is not computed again");
        var view = batches.batch("job");
        assertEquals(2, view.history().size());
        for (long i = from; i < to; ) {
            var page = batches.batchPage("job", view.revision(), i, 256);
            for (var row : page) assertEquals(Long.toString(i * i), row.value(), "index " + i++);
        }
    }

    private static LegioNode start(String cluster, String name, int[] ports, int index) {
        var config = LegioConfig.builder()
                .service(Batch.COORDINATION)
                .clusterName(cluster)
                .nodeId(name)
                .cpVoters("A", "B", "C")
                .partitionCount(7)
                .taskConcurrency(2)
                .port(ports[index])
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
        for (int port : ports) config.seeds("127.0.0.1:" + port);
        return LegioNode.start(config.build());
    }

    @Test
    void publishesTwoSegmentsAndReadsTheWinningChain() throws Exception {
        var batch = new Batch<>(9, 266, new Square());
        assertThrows(IllegalArgumentException.class, () -> batch.coordinated(CREDITS, "same", "same"));
        String cluster = UUID.randomUUID().toString();
        int[] ports = TestPorts.free(3);
        try (var a = start(cluster, "A", ports, 0);
                var b = start(cluster, "B", ports, 1);
                var c = start(cluster, "C", ports, 2)) {
            for (var node : List.of(a, b, c)) {
                while (!node.isReady() || node.members().size() != 3) {
                    Thread.sleep(20);
                }
            }
            var job = batch.coordinated(CREDITS, "output", "pages").readableBy("B");
            assertTrue(a.jobs().submitDetached("job", job).created());
            var jobs = b.jobs();
            while (!jobs.status("job").state().terminal()) {
                Thread.sleep(20);
            }
            var status = jobs.status("job");
            assertEquals(ClusterJobs.State.SUCCEEDED, status.state(), status.error());
            assertEquals(new ClusterJobs.MapOutput("output", 257), jobs.result("job"));
            assertFalse(a.jobs().submitDetached("job", job).created());
            var rows = b.<Long, Batch.Result<Long>>memberMap("output");
            for (long i = 9; i < 266; i++) {
                assertEquals(new Batch.Value<>(i, i * i), rows.get(i));
            }
        }
    }

    /// Gives another value on each call, so that a result names the attempt that computed it.
    private record Numbered(Gated gate) implements Batch.Function<Long> {
        private static final AtomicLong NEXT = new AtomicLong();

        @Override
        public Long apply(long index) throws InterruptedException {
            gate.apply(index);
            return NEXT.incrementAndGet();
        }
    }

    private record Heavy(int bytes) implements Batch.Function<byte[]> {
        @Override
        public byte[] apply(long index) {
            var value = new byte[bytes];
            Arrays.fill(value, (byte) index);
            return value;
        }
    }

    private record Context(LegioNode legio) implements TaskContext {
        @Override
        public Member member() {
            return legio.localMember();
        }

        @Override
        public <K, V> LegioMap<K, V> map(String name) {
            return legio.memberMap(name);
        }
    }

    private static List<Segment> chain(LegioNode node, String id, String pages) {
        var registry = MemberContext.of(node).engine(BatchProvider.class).mandates();
        var blobs = new Blobs(
                MemberContext.of(node), node.<String, byte[]>memberMap(pages).withConsistency(Consistency.QUORUM));
        var segments = new ArrayList<Segment>();
        for (String head = Manifest.of(registry.read(id)).head(); !head.isEmpty(); ) {
            segments.addFirst(Segment.decode(blobs.get(Segment.KIND, head)));
            head = segments.getFirst().previous();
        }
        return segments;
    }

    private static long written(LegioNode node, String pages) {
        return node.<String, byte[]>memberMap(pages).keySet().stream()
                .filter(key -> key.indexOf('/') == key.lastIndexOf('/'))
                .count();
    }

    @Test
    void twoAttemptsAtOnceContributeEachIndexOnce() throws Exception {
        String cluster = UUID.randomUUID().toString();
        int[] ports = TestPorts.free(3);
        var gate = Gated.create(265);
        var step = new Coordinated<>(9, 281, new Numbered(gate), CREDITS, "output", "pages");
        try (var a = start(cluster, "A", ports, 0);
                var b = start(cluster, "B", ports, 1);
                var c = start(cluster, "C", ports, 2);
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            awaitMembers(List.of(a, b, c));
            var registry = MemberContext.of(c).engine(BatchProvider.class).mandates();
            var first = pool.submit(() -> step.apply(new Context(a), "run"));
            await("second segment", () -> gate.calls().keySet().stream().anyMatch(i -> i >= 265));
            var second = pool.submit(() -> step.apply(new Context(b), "run"));
            await("takeover", () -> registry.read("run").mandate() == 2);

            // Both now compute the last segment. Only the owner of the mandate can commit its own.
            gate.open();
            assertEquals(new ClusterJobs.MapOutput("output", 272), second.get());
            var late = assertThrows(ExecutionException.class, first::get);
            assertTrue(late.getCause().getMessage().contains("Superseded"), late.getCause()::toString);

            var chain = chain(c, "run", "pages");
            assertEquals(List.of(9L, 265L), chain.stream().map(Segment::start).toList());
            assertEquals(281, chain.getLast().end());
            var format = MemberContext.of(c).serializer();
            var output = c.<Long, Batch.Result<Long>>memberMap("output");
            assertEquals(272, output.size());
            for (var segment : chain) {
                for (int i = 0; i < segment.rows().size(); i++) {
                    assertEquals(
                            format.fromBytes(segment.rows().get(i)),
                            output.get(segment.start() + i),
                            "a result outside of the committed chain");
                }
            }
        } finally {
            gate.open();
        }
    }

    @Test
    void largeResultsMakeShorterSegments() throws Exception {
        String cluster = UUID.randomUUID().toString();
        int[] ports = TestPorts.free(3);
        int bytes = 60_000;
        var credits = new Batch.Credits(3, 4_000_000, 1_000_000);
        try (var a = start(cluster, "A", ports, 0);
                var b = start(cluster, "B", ports, 1);
                var c = start(cluster, "C", ports, 2)) {
            awaitMembers(List.of(a, b, c));
            new Coordinated<>(0, 200, new Heavy(bytes), credits, "output", "pages").apply(new Context(a), "run");
            var chain = chain(b, "run", "pages");
            assertTrue(chain.size() >= 3, chain.size() + " segments");
            long next = 0;
            for (var segment : chain) {
                assertEquals(next, segment.start());
                assertTrue(segment.encode().length < 5 * 1024 * 1024);
                next = segment.end();
            }
            assertEquals(200, next);
            var output = c.<Long, Batch.Value<byte[]>>memberMap("output");
            for (long i = 0; i < 200; i++) {
                assertArrayEquals(new Heavy(bytes).apply(i), output.get(i).value());
            }
        }
    }

    @Test
    void aSegmentWaitsForItsSecondCopy() throws Exception {
        String cluster = UUID.randomUUID().toString();
        int[] ports = TestPorts.free(3);
        var nodes = new ArrayList<LegioNode>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 3; i++)
                nodes.add(start(cluster, List.of("A", "B", "C").get(i), ports, i));
            awaitMembers(nodes);
            var a = nodes.getFirst();
            nodes.removeLast().close();
            nodes.removeLast().close();
            awaitMembers(nodes);
            var blobs = new Blobs(
                    MemberContext.of(a), a.<String, byte[]>memberMap("pages").withConsistency(Consistency.QUORUM));
            var pending = pool.submit(() -> Blobs.confirmed(() -> blobs.put("segment", new byte[] {1, 2, 3})));
            assertThrows(TimeoutException.class, () -> pending.get(2, TimeUnit.SECONDS));
            nodes.add(start(cluster, "B", ports, 1));
            String digest = pending.get(60, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] {1, 2, 3}, blobs.get("segment", digest));
        } finally {
            nodes.forEach(LegioNode::close);
        }
    }

    @Test
    void aPausedBatchResumesAfterItsLastCommittedSegment() throws Exception {
        String cluster = UUID.randomUUID().toString();
        int[] ports = TestPorts.free(3);
        var function = Gated.create(265);
        try (var a = start(cluster, "A", ports, 0);
                var b = start(cluster, "B", ports, 1);
                var c = start(cluster, "C", ports, 2)) {
            awaitMembers(List.of(a, b, c));
            var job = new Batch<>(9, 281, function).coordinated(CREDITS, "output", "pages");
            a.jobs().submitDetached("job", job.controlledBy("B"));
            pauseInSecondSegment(b, function);
            assertStaysPaused(b, function);
            var pages = b.<String, byte[]>memberMap("pages").withConsistency(Consistency.QUORUM);
            new Blobs(MemberContext.of(b), pages).put(Segment.KIND, new byte[] {1});
            assertEquals(2, written(b, "pages"));
            resumeAndCheck(b, function, 9, 281);
            assertEquals(2, written(b, "pages"), "only the committed chain stays");
            assertEquals(4, pages.size());
        } finally {
            function.open();
        }
    }

    @Test
    void aPauseSurvivesTheLossOfTheMemberThatRanTheBatch() throws Exception {
        String cluster = UUID.randomUUID().toString();
        int[] ports = TestPorts.free(3);
        var function = Gated.create(265);
        var nodes = new ArrayList<LegioNode>();
        try {
            for (int i = 0; i < 3; i++)
                nodes.add(start(cluster, List.of("A", "B", "C").get(i), ports, i));
            awaitMembers(nodes);
            var first = nodes.getFirst();
            var job = new Batch<>(9, 281, function).coordinated(CREDITS, "output", "pages");
            first.jobs().submitDetached("job", job.controlledBy("A", "B", "C"));
            await("second segment", () -> function.calls().keySet().stream().anyMatch(i -> i >= 265));
            String owner = first.jobs().status("job").owner();
            var paused = pauseInSecondSegment(first, function);

            var lost = nodes.stream()
                    .filter(node -> node.localMember().uuid().equals(owner))
                    .findFirst()
                    .orElseThrow();
            nodes.remove(lost);
            TestCrash.crash(lost);
            awaitMembers(nodes);
            var survivor = nodes.getFirst();
            assertEquals(paused, DetachedBatches.on(survivor).batch("job"));
            assertStaysPaused(survivor, function);
            resumeAndCheck(survivor, function, 9, 281);
        } finally {
            function.open();
            nodes.forEach(LegioNode::close);
        }
    }
}
