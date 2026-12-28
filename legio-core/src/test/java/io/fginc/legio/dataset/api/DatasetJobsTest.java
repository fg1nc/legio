package io.fginc.legio.dataset.api;

import static io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus.CANCELLED;
import static io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus.COMMITTING;
import static io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus.EXPIRED;
import static io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus.FAILED;
import static io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus.RUNNING;
import static io.fginc.legio.dataset.api.DatasetJob.OutcomeStatus.SUCCEEDED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestMember;
import io.fginc.legio.TestPorts;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** {@link Datasets#jobs()} on three real nodes in this JVM. */
class DatasetJobsTest {

    /** Latches the tasks of a test wait on, by test run. */
    private static final Map<String, CountDownLatch> GATES = new ConcurrentHashMap<>();

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "dataset-jobs-" + UUID.randomUUID();
    private LegioNode a;
    private LegioNode b;
    private LegioNode c;

    @BeforeEach
    void startCluster() {
        int[] ports = TestPorts.free(3);
        a = start(ports[0], ports);
        b = start(ports[1], ports);
        c = start(ports[2], ports);
        await(
                "3 members",
                () -> List.of(a, b, c).stream()
                        .allMatch(n -> n.isReady()
                                && n.members().size() == 3
                                && n.serviceDirectory()
                                                .targets(Datasets.SERVICE)
                                                .size()
                                        == 3));
    }

    @AfterEach
    void stopAll() {
        GATES.remove(cluster);
        started.forEach(l -> TestMember.node(l).crash());
    }

    @Test
    void aFinishedJobIsSeenFromEveryMemberWithEachStageComplete() {
        Instant before = Instant.now();
        var dataset = Datasets.on(a)
                .range(0, 1_000, 6)
                .toKeyed(n -> n % 7, n -> 1)
                .reduceByKey(Integer::sum, Partitioning.hash(5));
        String plan = dataset.explain();
        long keys = dataset.count();
        assertEquals(7L, keys);

        for (LegioNode node : List.of(a, b, c)) {
            List<DatasetJob> jobs = Datasets.on(node).jobs();
            assertEquals(1, jobs.size(), jobs.toString());
            DatasetJob job = jobs.getFirst();
            assertEquals(DatasetJob.Status.SUCCEEDED, job.status());
            assertEquals(a.localMember().uuid(), job.submitter());
            assertEquals(a.localMember().uuid(), job.coordinator());
            assertNull(job.error());
            assertTrue(!job.submitted().isBefore(before.minusSeconds(1)), job.toString());
            assertTrue(!job.updated().isBefore(job.submitted()), job.toString());
            assertEquals(2, job.stages().size());
            DatasetJob.Stage first = job.stages().get(0);
            DatasetJob.Stage last = job.stages().get(1);
            assertEquals("6 slices → shuffle 0 (hash, 5 partitions)", first.description());
            assertEquals("shuffle 0 → result", last.description());
            var diagnostics = Datasets.on(node).jobDiagnostics(job.id()).orElseThrow();
            assertEquals(job, diagnostics.job());
            assertTrue(
                    plan.contains("Stage 0 (6 tasks): "
                            + diagnostics.stages().get(first.id()).explanation()),
                    plan);
            assertTrue(
                    plan.contains("Stage 1 (5 tasks): "
                            + diagnostics.stages().get(last.id()).explanation()),
                    plan);
            assertEquals(List.of(6, 5), List.of(first.tasks(), last.tasks()));
            assertTrue(first.complete() && last.complete(), job.toString());
            assertEquals(11, job.done());
            assertEquals(11, job.tasks());
            for (DatasetJob.Stage stage : job.stages()) {
                assertEquals(
                        stage.done(),
                        stage.doneBy().values().stream()
                                .mapToInt(Integer::intValue)
                                .sum());
                Set<String> members =
                        stage.doneBy().keySet().stream().map(Member::uuid).collect(Collectors.toSet());
                assertTrue(
                        List.of(a, b, c).stream()
                                .map(n -> n.localMember().uuid())
                                .collect(Collectors.toSet())
                                .containsAll(members),
                        members.toString());
            }
        }
    }

    @Test
    void aVersionOneClientCanStillDestructureAndRebuildAStage() {
        var handle = Datasets.on(a).range(0, 100, 4).countTracked();
        assertEquals(100L, handle.result().join());
        var progress = Datasets.on(b).job(handle.id()).orElseThrow();
        var original = progress.stages().getFirst();
        var rebuilt = switch (original) {
            case DatasetJob.Stage(
                    int id,
                    String description,
                    int partitions,
                    int tasks,
                    int done,
                    Map<Member, Integer> doneBy) ->
                new DatasetJob.Stage(id, description, partitions, tasks, done, doneBy);
        };
        assertEquals(original, rebuilt);
        assertEquals(original.hashCode(), rebuilt.hashCode());
        assertTrue(rebuilt.complete());
        assertThrows(UnsupportedOperationException.class, () -> rebuilt.doneBy().clear());
        var diagnostics = Datasets.on(b).jobDiagnostics().getFirst();
        assertEquals(progress, diagnostics.job());
        assertTrue(diagnostics.stages().get(rebuilt.id()).durationMicros() >= 0);
        assertThrows(
                UnsupportedOperationException.class, () -> diagnostics.stages().clear());
        assertTrue(Datasets.on(c).jobDiagnostics("unknown").isEmpty());
    }

    @Test
    void aCompletedJobIdentifiesThePartitionProcessingAHotKey() throws Exception {
        var handle = Datasets.on(a)
                .range(0, 1000, 3)
                .keyBy(n -> n < 900 ? 0L : n)
                .groupByKey(Partitioning.hash(3))
                .values()
                .mapPartitions(groups -> {
                    int largest = 0;
                    while (groups.hasNext())
                        largest = Math.max(largest, groups.next().size());
                    // Only the hot key takes the expensive path.
                    if (largest == 900) Thread.sleep(250);
                    return List.of(largest).iterator();
                })
                .collectTracked();
        List<Integer> sizes = handle.result().get(30, TimeUnit.SECONDS);
        var diagnostics = Datasets.on(c).jobDiagnostics(handle.id()).orElseThrow();
        assertEquals(DatasetJob.Status.SUCCEEDED, diagnostics.job().status());
        // The two small partitions may share a task. mapPartitions emits one size per task.
        var reduce = diagnostics.job().stages().get(1);
        assertEquals(3, reduce.partitions());
        assertEquals(reduce.tasks(), sizes.size());
        var slow = diagnostics.stages().get(1).slowest().getFirst();
        assertEquals(900, sizes.get(slow.unit()));
        int hot = new JobPlan.Partitioning(false, 3)
                .hashPartition(TestMember.node(a).serializer().toBytes(0L));
        assertEquals(hot, slow.partition());
        assertEquals(1, slow.partitionCount());
        assertTrue(slow.durationMicros() >= 200_000, slow::toString);
    }

    @Test
    void trackedActionsReturnTheirOwnResultsAndIdentifyExactlyOneJob() throws Exception {
        Dataset<Long> data = Datasets.on(a).range(0, 4, 2);
        var keyed = data.toKeyed(n -> n, n -> n * 2);
        DatasetJob.Handle<List<Long>> collected = data.collectTracked();
        DatasetJob.Handle<Optional<Long>> sum = data.reduceTracked(Long::sum);
        DatasetJob.Handle<Void> saved = keyed.saveToMapTracked("doubles");
        Dataset.CountJob count = keyed.countTracked();
        var each = data.foreachTracked(n -> {});
        var pairs = keyed.foreachTracked((k, v) -> {});
        assertEquals(List.of(0L, 1L, 2L, 3L), collected.result().get(30, TimeUnit.SECONDS));
        assertEquals(Optional.of(6L), sum.result().get(30, TimeUnit.SECONDS));
        assertNull(saved.result().get(30, TimeUnit.SECONDS));
        assertEquals(6L, b.<Long, Long>memberMap("doubles").get(3L));
        assertEquals(4L, count.result().get(30, TimeUnit.SECONDS));
        assertNull(each.result().get(30, TimeUnit.SECONDS));
        assertNull(pairs.result().get(30, TimeUnit.SECONDS));

        var ids = Set.of(collected.id(), sum.id(), saved.id(), count.id(), each.id(), pairs.id());
        assertEquals(ids, Datasets.on(b).jobs().stream().map(DatasetJob::id).collect(Collectors.toSet()));
        for (DatasetJob job : Datasets.on(b).jobs()) {
            assertEquals(job, Datasets.on(c).job(job.id()).orElseThrow());
            assertEquals(DatasetJob.Status.SUCCEEDED, job.status());
        }
        assertTrue(Datasets.on(c).job("unknown").isEmpty());
        assertThrows(NullPointerException.class, () -> Datasets.on(c).job(null));
    }

    @Test
    void aRunningJobShowsTheStagesItHasDone() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        GATES.put(cluster, gate);
        String run = cluster;
        var result = Datasets.on(b)
                .range(0, 100, 4)
                .toKeyed(n -> n % 3, n -> 1)
                .reduceByKey(Integer::sum, Partitioning.hash(3))
                .mapValues(v -> pass(run, v))
                .collectAsMapTracked();

        await(
                "the first stage done",
                () -> Datasets.on(c)
                        .job(result.id())
                        .map(j -> j.stages().getFirst().complete())
                        .orElse(false));
        DatasetJob running = Datasets.on(c).job(result.id()).orElseThrow();
        assertEquals(DatasetJob.Status.RUNNING, running.status());
        assertEquals(b.localMember().uuid(), running.submitter());
        assertEquals(4, running.stages().getFirst().done());
        assertEquals(0, running.stages().get(1).done());
        assertEquals(4, running.done());
        assertEquals(7, running.tasks());

        gate.countDown();
        assertEquals(Map.of(0L, 34, 1L, 33, 2L, 33), result.result().get(30, TimeUnit.SECONDS));
        DatasetJob done = Datasets.on(a).job(result.id()).orElseThrow();
        assertEquals(running.id(), done.id());
        assertEquals(DatasetJob.Status.SUCCEEDED, done.status());
        assertEquals(7, done.done());
    }

    @Test
    void aFailedJobShowsWhy() {
        assertThrows(
                Exception.class,
                () -> Datasets.on(c)
                        .range(0, 10, 2)
                        .map(n -> {
                            if (n == 7) {
                                throw new IllegalStateException("no sevens");
                            }
                            return n;
                        })
                        .count());

        Optional<DatasetJob> failed = Datasets.on(a).jobs().stream().findFirst();
        assertTrue(failed.isPresent());
        assertEquals(failed, Datasets.on(b).job(failed.orElseThrow().id()));
        assertEquals(DatasetJob.Status.FAILED, failed.get().status());
        assertEquals(c.localMember().uuid(), failed.get().submitter());
        assertTrue(failed.get().error().contains("no sevens"), failed.get().error());
    }

    private Datasets publishing() {
        return Datasets.on(a)
                .publishing(new DatasetJob.Access(
                        Duration.ofMinutes(2),
                        Set.of(b.localMember().uuid()),
                        Set.of(c.localMember().uuid())));
    }

    private DatasetJob.Outcome read(String id) {
        return Datasets.on(b).outcome(id).orElseThrow();
    }

    @Test
    void aPublishedCollectionNeverExposesAPrefixAndTraversalPublishesOnlyItsStatus() throws Exception {
        var data = publishing().range(0, 6, 4);
        var failed = data.collectTracked(5, Long.MAX_VALUE);
        var error = assertThrows(ExecutionException.class, () -> failed.result().get(30, TimeUnit.SECONDS));
        assertTrue(error.getCause() instanceof CollectLimitException);
        assertEquals(FAILED, read(failed.id()).status());
        assertNull(read(failed.id()).result());

        var completed = data.collectTracked(6, Long.MAX_VALUE);
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L), completed.result().get(30, TimeUnit.SECONDS));
        assertEquals(completed.result().join(), read(completed.id()).result());

        var visited = data.visitWhileTracked(n -> n < 2);
        assertFalse(visited.result().get(30, TimeUnit.SECONDS));
        assertEquals(false, read(visited.id()).result());
        assertTrue(read(visited.id()).externalEffectsPossible());
    }

    @Test
    void explorationPublishesTheActualResultIncludingEntriesAndEmptyLists() throws Exception {
        var data = publishing().range(0, 10, 4);
        var entries = data.keyBy(n -> "key-" + n).entries();
        var first = entries.firstTracked();
        assertEquals(Optional.of(Map.entry("key-0", 0L)), first.result().get(30, TimeUnit.SECONDS));
        assertEquals(first.result().join(), read(first.id()).result());

        var match = data.anyMatchTracked(n -> n == 1);
        assertTrue(match.result().get(30, TimeUnit.SECONDS));
        assertEquals(true, read(match.id()).result());
        assertTrue(read(match.id()).externalEffectsPossible());
        var empty = data.isEmptyTracked();
        assertFalse(empty.result().get(30, TimeUnit.SECONDS));
        assertEquals(false, read(empty.id()).result());
        assertFalse(read(empty.id()).externalEffectsPossible());

        var sample = entries.sampleTracked(3, 42);
        assertEquals(3, sample.result().get(30, TimeUnit.SECONDS).size());
        assertEquals(sample.result().join(), read(sample.id()).result());
        for (var zero : List.of(data.takeTracked(0), data.sampleTracked(0, 42))) {
            assertEquals(List.of(), zero.result().get(30, TimeUnit.SECONDS));
            assertEquals(List.of(), read(zero.id()).result());
            assertTrue(Datasets.on(b).job(zero.id()).isEmpty());
        }
    }

    @Test
    void publicationIsExplicitAndChecksReadAndCancelRightsIndependently() throws Exception {
        var local = Datasets.on(a).range(0, 5, 1).countTracked();
        assertEquals(5L, local.result().get(30, TimeUnit.SECONDS));
        assertTrue(Datasets.on(b).outcome(local.id()).isEmpty());
        assertFalse(Datasets.on(b).cancelJob(local.id()));
        var shared = Datasets.on(a)
                .publishing(new DatasetJob.Access(
                        Duration.ofMinutes(5), Set.of(b.localMember().uuid()), Set.of()));
        var count = shared.range(0, 5, 1).countTracked();
        assertEquals(5L, count.result().get(30, TimeUnit.SECONDS));
        assertEquals(5L, read(count.id()).result());
        var large = shared.range(0, 1, 1).map(n -> "x".repeat(8192)).collectTracked();
        large.result().get(30, TimeUnit.SECONDS);
        String preview =
                (String) Datasets.on(b).outcomePreview(large.id()).orElseThrow().result();
        assertEquals(4097, preview.length());
        assertTrue(preview.endsWith("…"));
        assertEquals(SUCCEEDED, read(count.id()).status());
        assertEquals(Optional.of(SUCCEEDED), Datasets.on(b).outcomeStatus(count.id()));
        assertFalse(Datasets.on(a).cancelJob(count.id()));
        assertThrows(SecurityException.class, () -> Datasets.on(b).cancelJob(count.id()));
        assertThrows(SecurityException.class, () -> Datasets.on(c).outcome(count.id()));
        assertEquals(
                "5", Datasets.on(b).outcomePreview(count.id()).orElseThrow().result());
        assertThrows(SecurityException.class, () -> Datasets.on(c).outcomePreview(count.id()));
        assertThrows(SecurityException.class, () -> Datasets.on(c).outcomeStatus(count.id()));
        assertThrows(SecurityException.class, () -> Datasets.on(c).cancelJob(count.id()));
        assertThrows(IllegalArgumentException.class, () -> Datasets.on(c).fromMap(DatasetPublications.MAP));
        assertThrows(IllegalArgumentException.class, () -> new DatasetJob.Access(Duration.ZERO, Set.of(), Set.of()));
    }

    /** The record constructor is called when a member decodes an application result. */
    private record Observed(String run) {
        Observed {
            CountDownLatch decoded = GATES.get(run);
            if (decoded != null) decoded.countDown();
        }
    }

    @Test
    void monitoringDoesNotDecodeApplicationObjects() throws Exception {
        String run = cluster;
        var job = publishing().range(0, 1, 1).map(n -> new Observed(run)).collectTracked();
        var expected = job.result().get(30, TimeUnit.SECONDS);
        CountDownLatch decoded = new CountDownLatch(1);
        GATES.put(run, decoded);
        assertEquals(Optional.of(SUCCEEDED), Datasets.on(b).outcomeStatus(job.id()));
        assertTrue(Datasets.on(b)
                .outcomePreview(job.id())
                .orElseThrow()
                .result()
                .toString()
                .contains("Observed"));
        assertEquals(1, decoded.getCount());
        assertEquals(expected, read(job.id()).result());
        assertEquals(0, decoded.getCount());
    }

    @Test
    void multipleCacheRetriesPreserveTheOriginalActionAndBoundTheId() {
        String original = a.nextId();
        String next = DatasetJob.retryId(original, a.nextId());
        String last = a.nextId();
        String retry = DatasetJob.retryId(next, last);
        assertEquals(last + "~" + original, retry);
        var job = new DatasetJob(
                retry,
                a.localMember().uuid(),
                a.localMember().uuid(),
                DatasetJob.Status.FAILED,
                Instant.now(),
                Instant.now(),
                List.of(),
                "lost cache");
        assertEquals(original, job.actionId());
    }

    @Test
    void expiredSuccessDiffersFromUnknownAndFromAFailedFinalReduction() throws Exception {
        var shared = Datasets.on(a)
                .publishing(new DatasetJob.Access(
                        Duration.ofMillis(200), Set.of(b.localMember().uuid()), Set.of()));
        var result = shared.range(1, 4, 3).reduceTracked(Long::sum);
        assertEquals(Optional.of(6L), result.result().get(30, TimeUnit.SECONDS));
        await("expired result", () -> read(result.id()).status() == EXPIRED);
        assertNull(read(result.id()).result());
        assertEquals(
                EXPIRED,
                Datasets.on(b).outcomePreview(result.id()).orElseThrow().status());
        assertNull(Datasets.on(b).outcomePreview(result.id()).orElseThrow().result());
        assertEquals(Optional.of(EXPIRED), Datasets.on(b).outcomeStatus(result.id()));
        assertTrue(read(result.id()).expiresAt().isBefore(Instant.now().plusMillis(1)));
        assertTrue(Datasets.on(b).outcome("unknown").isEmpty());

        var failure = publishing().range(1, 3, 2).reduceTracked((x, y) -> {
            throw new IllegalStateException("final reduction");
        });
        assertThrows(ExecutionException.class, () -> failure.result().get(30, TimeUnit.SECONDS));
        assertEquals(
                DatasetJob.Status.SUCCEEDED,
                Datasets.on(b).job(failure.id()).orElseThrow().status());
        assertEquals(FAILED, read(failure.id()).status());
        assertTrue(read(failure.id()).error().contains("final reduction"));
        assertNull(read(failure.id()).result());
    }

    @Test
    void largeResultsFailExplicitlyAndNamedOutputsKeepTheirReference() throws Exception {
        var data = publishing().range(0, 3, 2);
        var large = data.map(n -> new byte[100_000]).collectTracked();
        assertThrows(ExecutionException.class, () -> large.result().get(30, TimeUnit.SECONDS));
        assertEquals(FAILED, read(large.id()).status());
        assertTrue(read(large.id()).error().contains("saveToMapTracked"));
        assertNull(read(large.id()).result());

        var keyed = data.toKeyed(n -> n, n -> n + 4);
        var map = keyed.collectAsMapTracked();
        assertEquals(map.result().get(30, TimeUnit.SECONDS), read(map.id()).result());
        var saved = keyed.saveToMapTracked("sums");
        assertNull(saved.result().get(30, TimeUnit.SECONDS));
        assertEquals("sums", read(saved.id()).outputMap());
        assertTrue(read(saved.id()).externalEffectsPossible());
        assertEquals(6L, b.<Long, Long>memberMap("sums").get(2L));
        var empty = data.takeOrderedTracked(0, Long::compareTo);
        assertEquals(List.of(), empty.result().get(30, TimeUnit.SECONDS));
        assertEquals(List.of(), read(empty.id()).result());
        assertTrue(Datasets.on(b).job(empty.id()).isEmpty());
    }

    @Test
    void cancellationWinsAgainstLateCompletionAndWarnsOfExternalEffects() throws Exception {
        String run = cluster;
        CountDownLatch gate = new CountDownLatch(1);
        GATES.put(run, gate);
        try {
            var job = publishing().range(0, 5, 1).foreachTracked(n -> pass(run, n));
            assertEquals(RUNNING, read(job.id()).status());
            assertThrows(SecurityException.class, () -> Datasets.on(b).cancelJob(job.id()));
            assertTrue(Datasets.on(c).cancelJob(job.id()));
            assertTrue(Datasets.on(c).cancelJob(job.id()));
            assertThrows(CancellationException.class, () -> job.result().get(10, TimeUnit.SECONDS));
            assertTrue(read(job.id()).externalEffectsPossible());
            var local = publishing().range(0, 5, 1).map(n -> pass(run, n)).countTracked();
            assertTrue(local.result().cancel(true));
            gate.countDown();
            for (LegioNode member : started) {
                for (String id : List.of(job.id(), local.id())) {
                    var terminal = Datasets.on(member).outcome(id).orElseThrow();
                    assertEquals(CANCELLED, terminal.status());
                    assertNull(terminal.result());
                }
            }
        } finally {
            gate.countDown();
        }
    }

    private record BlockingSink(String run, boolean fail) implements DataSink<Long> {
        @Override
        public void write(String id, int partition, java.util.Iterator<? extends Long> elements, TaskContext task) {
            elements.forEachRemaining(n -> {});
        }

        @Override
        public void commit(String id, int partitions) {
            pass(run, id);
            if (fail) throw new IllegalStateException("sink commit");
        }
    }

    @Test
    void aCommitInProgressCannotBeCancelledOrReportedSuccessfulPrematurely() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        GATES.put(cluster, gate);
        try {
            var data = publishing().range(0, 5, 1);
            var job = data.writeTracked(new BlockingSink(cluster, true));
            await("committing", () -> read(job.id()).status() == COMMITTING);
            assertFalse(Datasets.on(c).cancelJob(job.id()));
            assertFalse(job.result().cancel(true));
            gate.countDown();
            assertThrows(ExecutionException.class, () -> job.result().get(30, TimeUnit.SECONDS));
            assertEquals(FAILED, read(job.id()).status());
            assertTrue(read(job.id()).externalEffectsPossible());
            assertTrue(read(job.id()).error().contains("sink commit"));
            var saved = data.writeTracked(new BlockingSink(cluster, false));
            assertEquals(5L, saved.result().get(30, TimeUnit.SECONDS));
            assertEquals(5L, read(saved.id()).result());
        } finally {
            gate.countDown();
        }
    }

    @Test
    void aNewJvmReadsTheRankingAfterTheSubmitterLeaves(@TempDir Path temp) throws Exception {
        var shared =
                Datasets.on(a).publishing(new DatasetJob.Access(Duration.ofMinutes(3), Set.of("reader"), Set.of()));
        var ranking = shared.range(0, 100, 4)
                .toKeyed(n -> n, n -> 2 * n)
                .entries()
                .takeOrderedTracked(3, (x, y) -> Long.compare(y.getValue(), x.getValue()));
        assertEquals(3, ranking.result().get(30, TimeUnit.SECONDS).size());
        a.shutdown();
        started.remove(a);
        await(
                "submitter left",
                () -> b.isReady()
                        && c.isReady()
                        && b.members().size() == 2
                        && c.members().size() == 2);
        Path log = temp.resolve("reader.log");
        Process reader = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        System.getProperty("java.class.path"),
                        Reader.class.getName(),
                        cluster,
                        Integer.toString(TestPorts.free(1)[0]),
                        Integer.toString(b.localMember().port()),
                        ranking.id())
                .redirectErrorStream(true)
                .redirectOutput(log.toFile())
                .start();
        try {
            assertTrue(reader.waitFor(45, TimeUnit.SECONDS), "reader did not stop");
            assertEquals(0, reader.exitValue(), Files.readString(log));
        } finally {
            if (reader.isAlive()) reader.destroyForcibly();
        }
    }

    public static final class Reader {
        public static void main(String[] args) {
            try (LegioNode node = LegioNode.start(LegioConfig.builder()
                    .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                    .clusterName(args[0])
                    .nodeId("reader")
                    .liteMember(true)
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .port(Integer.parseInt(args[1]))
                    .multicast(false)
                    .seeds("127.0.0.1:" + args[2])
                    .build())) {
                await("reader joined", () -> node.isReady() && node.members().size() == 3);
                var outcome = Datasets.on(node).outcome(args[3]).orElseThrow();
                var expected = List.of(Map.entry(99L, 198L), Map.entry(98L, 196L), Map.entry(97L, 194L));
                if (outcome.status() != SUCCEEDED || !expected.equals(outcome.result())) {
                    throw new AssertionError(outcome);
                }
            }
        }
    }

    /** {@code value}, once the gate of {@code run} opens. */
    private static <T> T pass(String run, T value) {
        try {
            GATES.get(run).await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        return value;
    }

    private LegioNode start(int port, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("Timed out waiting for " + what);
    }
}
