package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.spi.Serializer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Two data members. A lite submitter observes exactly which result values it decodes. */
class DistributedStreamTest {
    private final List<LegioNode> nodes = new ArrayList<>();
    private final RecordingSerializer received = new RecordingSerializer();
    private LegioNode lite;

    @BeforeEach
    void start() throws InterruptedException {
        int[] ports = TestPorts.free(3);
        String cluster = "distributed-stream-" + UUID.randomUUID();
        for (int port : ports) {
            var config = LegioConfig.builder()
                    .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                    .clusterName(cluster)
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .persistIdentity(false)
                    .multicast(false)
                    .port(port)
                    .portAutoIncrement(false)
                    .partitionCount(31)
                    .banner(false);
            for (int seed : ports) config.seeds("127.0.0.1:" + seed);
            if (port == ports[2]) config.liteMember(true).serializer(received);
            nodes.add(LegioNode.start(config.build()));
        }
        lite = nodes.getLast();
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (nodes.stream().anyMatch(node -> !node.isReady() || node.members().size() != 3)) {
            assertTrue(System.nanoTime() < deadline, "three ready members");
            Thread.sleep(20);
        }
    }

    @AfterEach
    void stop() {
        nodes.forEach(node -> node.node().crash());
    }

    @Test
    void aMapSumReadsAtExecutionAndReturnsOnlyNonEmptyPartitionSubtotals() {
        var projected = Datasets.on(lite).<Integer, String>fromMap("amounts").values().stream()
                .map(Integer::parseInt)
                .filter(n -> n > 0)
                .mapToLong(Integer::longValue);
        assertTrue(Datasets.on(lite).jobs().isEmpty());

        LegioMap<Integer, String> map = nodes.getFirst().memberMap("amounts");
        Map<Integer, String> input = new HashMap<>();
        Map<Integer, Long> subtotals = new HashMap<>();
        for (int i = 0; i < 500; i++) {
            int partition = map.partitionOf(i);
            int amount = partition % 3 == 0 ? -1 : i + 1;
            input.put(i, Integer.toString(amount));
            if (amount > 0) subtotals.merge(partition, (long) amount, Long::sum);
        }
        map.putAll(input);
        received.values.clear();
        assertEquals(subtotals.values().stream().mapToLong(Long::longValue).sum(), projected.sum());
        assertEquals(
                subtotals.values().stream().sorted().toList(),
                received.values.stream().map(Long.class::cast).sorted().toList());
        assertEquals(0, Datasets.on(lite).localStats().partitions());
        var job = Datasets.on(lite).jobs().getFirst();
        assertEquals(1, job.stages().size());
        assertEquals(
                nodes.subList(0, 2).stream().map(LegioNode::localMember).collect(Collectors.toSet()),
                job.stages().getFirst().doneBy().keySet());
        for (var node : nodes) assertEquals(0, Datasets.on(node).localStats().shuffleBytesWritten());

        map.clear();
        assertEquals(0, projected.sum());
    }

    @Test
    void comparesWithJavaAndDatasetAcrossUnequalAndEmptyPartitions() {
        var input = List.of("-2", "3", "7", "0", "7", "10", "20");
        var expected = input.stream()
                .map(Integer::valueOf)
                .filter(n -> n > 0)
                .mapToLong(n -> n * 2L)
                .summaryStatistics();
        for (int slices : List.of(3, 10)) {
            var source = Datasets.on(lite).fromCollection(input, slices);
            var dataset = source.map(Integer::valueOf).filter(n -> n > 0);
            var stream = source.stream().map(Integer::valueOf).filter(n -> n > 0);
            var values = stream.mapToLong(n -> n * 2L);
            assertEquals(expected.getCount(), stream.count());
            assertEquals(dataset.count(), values.count());
            assertEquals(expected.getSum(), values.sum());
            assertEquals(dataset.sum(n -> n * 2L), values.sum());
            assertEquals(expected.getMin(), values.min().orElseThrow());
            assertEquals(expected.getMax(), values.max().orElseThrow());
            assertEquals(expected.getAverage(), values.average().orElseThrow());
            assertEquals(dataset.avg(n -> n * 2L), values.average());
        }
    }

    @Test
    void emptyAndOverflowFollowDatasetRules() {
        var empty = Datasets.on(lite).range(0, 5, 6).stream().filter(n -> n < 0).mapToLong(n -> n);
        assertEquals(0, empty.sum());
        assertEquals(0, empty.count());
        assertTrue(empty.min().isEmpty());
        assertTrue(empty.max().isEmpty());
        assertTrue(empty.average().isEmpty());

        var large = Datasets.on(lite).fromCollection(List.of(Long.MAX_VALUE, 1L), 2).stream()
                .mapToLong(Long::longValue);
        assertThrows(ArithmeticException.class, large::sum);
        assertThrows(ArithmeticException.class, large::average);
        assertEquals(Long.MAX_VALUE, large.max().orElseThrow());
    }

    @Test
    void invalidFunctionsAndNonSerializableCapturesFailBeforeSubmission() {
        var stream = Datasets.on(lite).range(0, 10, 4).stream();
        assertThrows(NullPointerException.class, () -> stream.filter(null));
        assertThrows(NullPointerException.class, () -> stream.map(null));
        assertThrows(NullPointerException.class, () -> stream.mapToLong(null));

        Object incompatible = new Object();
        var values = stream.mapToLong(n -> n + incompatible.hashCode());
        var failure = assertThrows(LegioException.class, values::sum);
        assertTrue(failure.getMessage().contains("Serializable"), failure::getMessage);
        assertThrows(LegioException.class, values::count);
        assertTrue(Datasets.on(lite).jobs().isEmpty());
    }

    private static final class RecordingSerializer implements Serializer {
        final List<Object> values = new CopyOnWriteArrayList<>();
        private final Serializer delegate = new DefaultSerializer(List.of(), Map.of(), true);

        @Override
        public byte[] toBytes(Object value) {
            return delegate.toBytes(value);
        }

        @Override
        public Object fromBytes(byte[] bytes) {
            Object value = delegate.fromBytes(bytes);
            values.add(value);
            return value;
        }
    }
}
