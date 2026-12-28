package io.fginc.legio;

import static io.fginc.legio.dataset.api.Filter.and;
import static io.fginc.legio.dataset.api.Filter.eq;
import static io.fginc.legio.dataset.api.Filter.ge;
import static io.fginc.legio.dataset.api.Filter.lt;
import static io.fginc.legio.dataset.api.Filter.or;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.JobPlan;
import io.fginc.legio.dataset.api.Partitioning;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.api.StreamSink;
import io.fginc.legio.stream.api.Streams;
import java.time.Duration;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** External sources and sinks on three real nodes in this JVM ({@link DatasetIoFixtures}). */
class DatasetIoTest {

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "dataset-io-" + UUID.randomUUID();
    private final String run = UUID.randomUUID().toString();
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
        started.forEach(l -> l.node().crash());
        DatasetIoFixtures.forget(run);
    }

    @Test
    void aSourceIsReadOneSplitPerPartition() {
        Dataset<Row> numbers = Datasets.on(a).read(new DatasetIoFixtures.Numbers(run, 5, 100, List.of()));

        assertEquals(5, numbers.partitions());
        assertEquals(500, numbers.count());
        List<Integer> read = numbers.map(row -> (Integer) row.get("n")).collect();
        assertEquals(IntStream.range(0, 500).boxed().toList(), read, "partition after partition, in split order");
        assertTrue(numbers.explain().startsWith("Stage 0 (5 tasks): numbers (5 splits) → result"), numbers.explain());
    }

    @Test
    void theFiltersASourceAcceptsArePushedToItTheOthersRunAfter() {
        Dataset<Row> numbers = Datasets.on(a).read(new DatasetIoFixtures.Numbers(run, 4, 50, List.of()));
        Dataset<Row> filtered =
                numbers.where(and(ge("n", 30), eq("group", "g3"))).where(lt("n", 120));

        String plan = filtered.explain();
        assertTrue(plan.contains("numbers (4 splits) where n >= 30 and n < 120 → where group = 'g3'"), plan);
        List<Integer> kept = filtered.map(row -> (Integer) row.get("n")).collect();
        assertEquals(List.of(33, 43, 53, 63, 73, 83, 93, 103, 113), kept);
        assertEquals(
                "external source where … → where … → map → result",
                Datasets.on(a).jobDiagnostics().getFirst().stages().get(0).explanation());
        assertEquals(
                Map.of(
                        0,
                        "n >= 30 and n < 120",
                        1,
                        "n >= 30 and n < 120",
                        2,
                        "n >= 30 and n < 120",
                        3,
                        "n >= 30 and n < 120"),
                DatasetIoFixtures.PUSHED.get(run),
                "every split was read with the pushed filter");

        // An or mixing columns cannot go to the source: it runs on the rows read.
        Dataset<Row> mixed = numbers.where(or(lt("n", 2), eq("group", "g9")));
        assertTrue(mixed.explain().contains("numbers (4 splits) → where n < 2 or group = 'g9'"), mixed.explain());
        assertEquals(22, mixed.count());
    }

    @Test
    void aFilterAfterAnotherTransformationIsAPlainFilter() {
        Dataset<Map<String, Object>> maps = Datasets.on(a)
                .read(new DatasetIoFixtures.Numbers(run, 2, 10, List.of()))
                .map(Row::toMap);
        Dataset<Map<String, Object>> small = maps.where(lt("n", 3));

        assertTrue(small.explain().contains("→ map → where n < 3"), small.explain());
        assertEquals(3, small.count());
        assertEquals("none", DatasetIoFixtures.PUSHED.get(run).get(0));
    }

    @Test
    void eachSplitIsReadOnTheMemberItPrefers() {
        List<String> uuids = List.of(
                b.localMember().uuid(), c.localMember().uuid(), a.localMember().uuid());
        Dataset<Row> numbers = Datasets.on(a).read(new DatasetIoFixtures.Numbers(run, 6, 10, uuids));

        List<Row> rows = numbers.collect();
        assertEquals(60, rows.size());
        for (Row row : rows) {
            int split = (Integer) row.get("n") / 10;
            assertEquals(uuids.get(split % 3), row.get("reader"), "split " + split + " read on its member");
        }
    }

    @Test
    void aSourceWithoutSplitsIsOneEmptyPartition() {
        Dataset<Row> none = Datasets.on(a).read(new DatasetIoFixtures.Numbers(run, 0, 10, List.of()));
        assertEquals(1, none.partitions());
        assertEquals(0, none.count());
    }

    @Test
    void aWriteCommitsEveryPartitionOnceAndCountsTheElements() {
        Dataset<Row> totals = Datasets.on(a)
                .range(0, 1_000, 4)
                .toKeyed(n -> n % 7, n -> n)
                .reduceByKey(Long::sum, Partitioning.hash(3))
                .entries()
                .map(e -> Row.of(List.of("key", "total"), e.getKey(), e.getValue()));

        long written = totals.write(new DatasetIoFixtures.Memory(run));

        assertEquals(7, written);
        Map<Integer, List<Row>> committed = DatasetIoFixtures.committed(run);
        assertEquals(new TreeSet<>(List.of(0, 1, 2)), new TreeSet<>(committed.keySet()), "one entry per partition");
        Map<Long, Long> saved = committed.values().stream()
                .flatMap(Collection::stream)
                .collect(Collectors.toMap(r -> (Long) r.get("key"), r -> (Long) r.get("total")));
        Map<Long, Long> expected = LongTotals.of(1_000, 7);
        assertEquals(expected, saved);
        assertEquals(List.of("prepare 3", "commit 3"), DatasetIoFixtures.LIFECYCLE.get(run));
    }

    @Test
    void aSourceReadIsWrittenToASinkPartitionByPartition() {
        long written = Datasets.on(a)
                .read(new DatasetIoFixtures.Numbers(run, 3, 20, List.of()))
                .where(ge("n", 5))
                .write(new DatasetIoFixtures.Memory(run));

        assertEquals(55, written);
        Map<Integer, List<Row>> committed = DatasetIoFixtures.committed(run);
        assertEquals(15, committed.get(0).size());
        assertEquals(20, committed.get(1).size());
        assertEquals(20, committed.get(2).size());
    }

    @Test
    void trackedWriteSeparatesPreparationFromJobExecution() {
        Dataset<Row> numbers = Datasets.on(a).read(new DatasetIoFixtures.Numbers(run, 2, 5, List.of()));
        var refused = numbers.writeTracked(new Refusing());
        assertTrue(refused.result().isCompletedExceptionally());
        assertTrue(Datasets.on(b).job(refused.id()).isEmpty());

        var written = numbers.writeTracked(new DatasetIoFixtures.Memory(run));
        assertEquals(10L, written.result().join());
        assertEquals(List.of("prepare 2", "commit 2"), DatasetIoFixtures.LIFECYCLE.get(run));
        assertEquals(
                DatasetJob.Status.SUCCEEDED,
                Datasets.on(b).job(written.id()).orElseThrow().status());
    }

    @Test
    void aSinkThatFailsToPrepareFailsTheWriteBeforeAnyTask() {
        DataSink<Row> refusing = new Refusing();
        Dataset<Row> numbers = Datasets.on(a).read(new DatasetIoFixtures.Numbers(run, 2, 5, List.of()));
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> numbers.write(refusing));
        assertEquals("destination not empty", e.getMessage());
    }

    @Test
    void aSourceReadAndCachedIsReadOnceThenServedFromTheCache() {
        Dataset<Row> cached = Datasets.on(a)
                .read(new DatasetIoFixtures.Numbers(run, 4, 25, List.of()))
                .where(ge("n", 10))
                .cache();
        assertTrue(cached.explain().contains("numbers (4 splits) where n >= 10 → into cache"), cached.explain());

        assertEquals(90, cached.count(), "the first action reads the source and stores");
        assertEquals(4, DatasetIoFixtures.reads(run));

        List<Integer> again = cached.map(row -> (Integer) row.get("n")).collect();
        assertEquals(IntStream.range(10, 100).boxed().toList(), again);
        assertEquals(4, DatasetIoFixtures.reads(run), "the second action reads the cache, not the source");
        assertTrue(cached.explain().startsWith("Stage 0 (4 tasks): cache "), cached.explain());
        cached.unpersist();
    }

    @Test
    void aCachedDatasetIsWrittenToASinkWhileStoredAndOnceStored() {
        String second = run + "-again";
        try {
            Dataset<Row> cached = Datasets.on(a)
                    .read(new DatasetIoFixtures.Numbers(run, 3, 10, List.of()))
                    .cache();

            // One stage stores the cache and writes the sink: both get the partition number.
            assertEquals(30, cached.write(new DatasetIoFixtures.Memory(run)));
            assertEquals(3, DatasetIoFixtures.reads(run));
            Map<Integer, List<Row>> first = DatasetIoFixtures.committed(run);
            for (int p = 0; p < 3; p++) {
                List<Integer> numbers =
                        first.get(p).stream().map(r -> (Integer) r.get("n")).toList();
                assertEquals(IntStream.range(p * 10, p * 10 + 10).boxed().toList(), numbers, "partition " + p);
            }

            // Then written again from the stored partitions, without reading the source.
            assertEquals(30, cached.write(new DatasetIoFixtures.Memory(second)));
            assertEquals(3, DatasetIoFixtures.reads(run), "the cache was read, not the source");
            assertEquals(first, DatasetIoFixtures.committed(second), "the same rows in the same partitions");
            assertEquals(List.of("prepare 3", "commit 3"), DatasetIoFixtures.LIFECYCLE.get(second));
            cached.unpersist();
        } finally {
            DatasetIoFixtures.forget(second);
        }
    }

    /** The totals of {@code n % keys} for the numbers below {@code count}. */
    private static final class LongTotals {
        static Map<Long, Long> of(long count, long keys) {
            Map<Long, Long> totals = new java.util.HashMap<>();
            for (long n = 0; n < count; n++) {
                totals.merge(n % keys, n, Long::sum);
            }
            return totals;
        }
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
        if (port == seedPorts[1]) builder.service(LegioFiles.SERVICE);
        if (port == seedPorts[2]) builder.service(Streams.SERVICE);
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

    /** The caller can enumerate splits. Only a member with Files can read one. */
    private record FilesSource(String preferred, Set<Capability> requirements)
            implements DataSource<String, DatasetIoFixtures.Range> {
        @Override
        public List<DatasetIoFixtures.Range> splits() {
            return List.of(new DatasetIoFixtures.Range(0, 0, 1, List.of(preferred)));
        }

        @Override
        public Iterator<String> read(DatasetIoFixtures.Range split, Filter filter, TaskContext task) {
            return List.of(task.member().uuid()).iterator();
        }
    }

    private record StreamSink() implements DataSink<String> {
        @Override
        public Set<Capability> requirements() {
            return Set.of(Streams.SERVICE);
        }

        @Override
        public void write(String writeId, int partition, Iterator<? extends String> elements, TaskContext task) {
            elements.forEachRemaining(ignored -> {});
        }
    }

    @Test
    void aFusedReadAndWriteNeedOneExecutorButAShuffleAllowsDifferentOnes() {
        var input = Datasets.on(a).read(new FilesSource(a.localMember().uuid(), Set.of(LegioFiles.SERVICE)));
        assertEquals(List.of(b.localMember().uuid()), input.collect(), "placement overrides the split preference");
        var refused = input.cache().writeTracked(new StreamSink());
        assertTrue(refused.result().isCompletedExceptionally());
        assertTrue(Datasets.on(a).job(refused.id()).isEmpty());
        var error = assertThrows(LegioException.class, () -> input.write(new StreamSink()));
        assertTrue(error.getMessage().contains("files"), error.getMessage());
        assertTrue(error.getMessage().contains("stream"), error.getMessage());

        var write = input.repartition(2).writeTracked(new StreamSink());
        assertEquals(1L, write.result().join());
        var stages = Datasets.on(a).job(write.id()).orElseThrow().stages();
        assertEquals(Set.of(b.localMember()), stages.getFirst().doneBy().keySet());
        assertEquals(Set.of(c.localMember()), stages.getLast().doneBy().keySet());
    }

    private byte[] incomingTask(Set<Capability> required) {
        var stage = new JobPlan.Stage(
                0, 1, List.of(new JobPlan.MapInput("unused")), new JobPlan.ResultOutput(), new byte[0], required);
        return Codec.encode(out -> {
            out.writeUTF("stale");
            out.writeUTF(b.localMember().uuid());
            JobPlan.writeStage(out, stage);
            out.writeInt(1);
            out.writeInt(0);
            out.writeLong(1);
            out.writeInt(1);
            out.writeInt(0);
            out.writeInt(0);
        });
    }

    @Test
    void drainingRefusesAnAlreadyDispatchedPartitionWithoutFailingTheJob() throws Exception {
        var membership =
                (io.fginc.legio.internal.cluster.SwimMembership) a.node().membership();
        membership.maintenanceRequested(true);
        try {
            var reply = MemberContext.of(a)
                    .engine(io.fginc.legio.dataset.api.DatasetEngine.class)
                    .execute(incomingTask(Set.of()));
            Codec.decodeExact(reply, in -> {
                assertEquals(1, in.readInt());
                assertEquals(0, in.readInt());
                assertEquals(1, in.readByte()); // NotServed, eligible for reassignment
                return null;
            });
        } finally {
            membership.maintenanceRequested(false);
        }
    }

    @Test
    void aStaleTargetRejectsAnIncomingTaskBeforeOpeningItsPipeline() {
        // The coordinator still believes A has Files. The pipeline is unreadable.
        var task = incomingTask(Set.of(LegioFiles.SERVICE));
        var error = assertThrows(
                LegioException.class,
                () -> MemberContext.of(a)
                        .engine(io.fginc.legio.dataset.api.DatasetEngine.class)
                        .execute(task));
        assertTrue(error.getMessage().contains("files@1"), error.getMessage());
    }

    @Test
    void aMissingRuntimeIsRefusedBeforeSinkPreparationAndTheMapCountShortcut() {
        var restricted = Datasets.on(a).requiring(new Capability("files", LegioFiles.SERVICE.version() + 1));
        var input = restricted.read(new DatasetIoFixtures.Numbers(run, 1, 1, List.of()));
        var failed = assertThrows(LegioException.class, () -> input.write(new Refusing()));
        assertTrue(failed.getMessage().contains("files"), failed.getMessage());
        assertEquals(0, DatasetIoFixtures.reads(run));
        assertThrows(LegioException.class, () -> restricted.fromMap("test").count());
        assertEquals(0, Datasets.on(a).fromMap("test").count());
    }

    /** A sink whose destination is never ready. */
    private record Refusing() implements DataSink<Row> {
        @Override
        public void prepare(String writeId, int partitions) {
            throw new IllegalStateException("destination not empty");
        }

        @Override
        public void write(String writeId, int partition, Iterator<? extends Row> elements, TaskContext task) {
            throw new AssertionError("never written");
        }
    }
}
