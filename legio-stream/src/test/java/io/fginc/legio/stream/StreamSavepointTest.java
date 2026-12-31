package io.fginc.legio.stream;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.ReliableTopic;
import io.fginc.legio.TestPorts;
import io.fginc.legio.stream.api.KeyedProcessFunction;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.StreamSavepoint;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.TopicStreamSink;
import io.fginc.legio.stream.api.TopicStreamSource;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(150)
class StreamSavepointTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String SCHEMA = "counts-v1";
    private static final int CAPACITY = 256;
    private static final List<Integer> KEYS = IntStream.range(0, 24).boxed().toList();

    @Test
    void restoreOnTwoMembersPreservesInputPositionAndRedistributesKeys() throws Exception {
        var ports = TestPorts.free(2);
        String cluster = UUID.randomUUID().toString();
        try (var a = member(cluster, ports[0], ports[0]);
                var b = member(cluster, ports[1], ports[0])) {
            await(() -> ready(a) && ready(b));
            var in = b.<Integer>memberTopic("in", CAPACITY);
            var out = a.<String>memberTopic("out", CAPACITY);
            var plan = Streams.on(a)
                    .from(TopicStreamSource.<Integer>of("in", CAPACITY), WatermarkStrategy.none())
                    .keyBy(value -> value)
                    .process((Integer key, Integer value, KeyedProcessFunction.Context<Integer, String> context) -> {
                        KeyedProcessFunction.ValueState<Integer> count = context.state("count");
                        int next = count.value() == null ? 1 : count.value() + 1;
                        count.update(next);
                        context.emit(key + "=" + next);
                    })
                    .to(TopicStreamSink.<String>of("out", CAPACITY));
            in.publishAll(KEYS);
            var original = plan.start("count", 1);
            awaitBatch(out, 1);
            assertTrue(original.awaitCheckpoint(1, TIMEOUT), original::error);
            // Sink publication happens at prepare time. Wait for a later complete
            // checkpoint so that this savepoint definitely covers the whole batch.
            long first = original.savepoint(SCHEMA).checkpoint();
            assertTrue(original.awaitCheckpoint(first + 1, TIMEOUT), original::error);
            var saved = Streams.on(b).job(original.id()).savepoint(SCHEMA);
            assertEquals(original.id(), saved.job());
            assertTrue(saved.checkpoint() > first);
            byte[] bytes = saved.toBytes();
            var restored = StreamSavepoint.fromBytes(bytes);
            assertEquals(SCHEMA, restored.schema());
            bytes[bytes.length / 2] ^= 1;
            assertThrows(IOException.class, () -> StreamSavepoint.fromBytes(bytes));
            assertThrows(IllegalStateException.class, () -> plan.startFrom("duplicate", 3, SCHEMA, restored));
            original.cancel();
            assertEquals(StreamJob.Status.CANCELLED, original.awaitTermination(TIMEOUT));
            assertThrows(IllegalArgumentException.class, () -> plan.startFrom("wrong", 3, "counts-v2", restored));

            // Some records arrive before the new readers start, others after the first
            // new checkpoint. Every key must resume at two, even on a different worker.
            in.publishAll(KEYS);
            var resumed = plan.startFrom("continued", 3, SCHEMA, restored);
            assertNotEquals(original.id(), resumed.id());
            awaitBatch(out, 2);
            assertTrue(resumed.awaitCheckpoint(1, TIMEOUT), resumed::error);
            in.publishAll(KEYS);
            awaitBatch(out, 3);
            var again = resumed.savepoint(SCHEMA);
            assertEquals(resumed.id(), again.job());
            resumed.cancel();
            assertEquals(StreamJob.Status.CANCELLED, resumed.awaitTermination(TIMEOUT));
            assertEquals(3L * KEYS.size(), out.read(0, 0).next());
        }
    }

    private static void awaitBatch(ReliableTopic<String> topic, int batches) throws InterruptedException {
        var expected = new ArrayList<String>();
        for (int i = 1; i <= batches; i++) {
            for (int key : KEYS) expected.add(key + "=" + i);
        }
        await(() -> topic.read(0, 0).next() >= expected.size());
        assertEquals(
                expected.stream().sorted().toList(),
                topic.read(0, CAPACITY).messages().stream().sorted().toList());
    }

    private static LegioNode member(String cluster, int port, int seed) {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .service(Streams.SERVICE)
                .option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofSeconds(1))
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .seeds("127.0.0.1:" + seed)
                .partitionCount(17)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build());
    }

    private static boolean ready(LegioNode node) {
        return node.isReady()
                && node.serviceDirectory().targets(Streams.SERVICE).size() == 2;
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("Timed out waiting for stream progress");
            Thread.sleep(50);
        }
    }
}
