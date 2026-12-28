package io.fginc.legio.stream.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.ReliableTopic;
import io.fginc.legio.TestMember;
import io.fginc.legio.TestPorts;
import io.fginc.legio.spi.MapTracer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * What a stream reading or writing a topic asks of the cluster, counted by a {@link MapTracer}: a
 * reader's poll is one read on the primary of the messages it lacks, a writer publishes by batches.
 * Neither reads the whole topic entry nor writes it back from the client.
 */
class TopicStreamCostTest {

    private static final Map<String, LongAdder> OPERATIONS = new ConcurrentHashMap<>();
    private static LegioNode legio;

    @BeforeAll
    static void start() {
        legio = LegioNode.start(LegioConfig.builder()
                .clusterName("topic-cost-" + UUID.randomUUID())
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .persistIdentity(false)
                .port(TestPorts.free(1)[0])
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .mapTracer(operation -> {
                    OPERATIONS.computeIfAbsent(operation, o -> new LongAdder()).increment();
                    return successful -> {};
                })
                .build());
    }

    @AfterAll
    static void stop() {
        TestMember.node(legio).crash();
    }

    @BeforeEach
    void clear() {
        OPERATIONS.clear();
    }

    private static Map<String, Long> operations() {
        Map<String, Long> counted = new TreeMap<>();
        OPERATIONS.forEach((op, n) -> counted.put(op, n.sum()));
        return counted;
    }

    @Test
    void aSinkPublishesByBatches() throws Exception {
        String name = "sink-" + UUID.randomUUID();
        StreamSink<Integer> sink = TopicStreamSink.of(name, 10_000);
        try (var writer = sink.open(0, 1, StreamConnectorsTest.task(legio))) {
            OPERATIONS.clear();
            for (int i = 0; i < 1000; i++) {
                writer.write(i);
            }
            writer.commit(1, writer.prepare(1));
        }
        // 1000 elements: three full batches of 256, the rest at prepare
        assertEquals(Map.of("BufferAppend", 4L), operations());
        assertEquals(
                IntStream.range(0, 1000).boxed().toList(),
                legio.<Integer>memberTopic(name, 10_000).read(0, 2000).messages());
    }

    @Test
    void aReaderFollowingATopicReadsOnlyWhatItLacks() throws Exception {
        String name = "source-" + UUID.randomUUID();
        ReliableTopic<String> topic = legio.memberTopic(name, 1000);
        IntStream.range(0, 1000).forEach(i -> topic.publish("old " + i));
        TopicStreamSource<String> source =
                TopicStreamSource.<String>of(name, 1000).fromNewest();
        List<String> got = new ArrayList<>();
        StreamSource.Emitter<String> out = new StreamSource.Emitter<>() {
            @Override
            public void emit(String element) {
                got.add(element);
            }

            @Override
            public void emit(String element, long eventTime) {
                got.add(element);
            }
        };
        try (var reader = source.open(
                source.splits(StreamConnectorsTest.task(legio)).get(0), null, StreamConnectorsTest.task(legio))) {
            OPERATIONS.clear();
            for (int i = 0; i < 20; i++) {
                topic.publish("new " + i);
                int before = got.size();
                while (got.size() == before) {
                    reader.poll(Duration.ofMillis(5), out);
                }
            }
        }
        assertEquals(IntStream.range(0, 20).mapToObj(i -> "new " + i).toList(), got);
        Map<String, Long> ops = operations();
        assertEquals(20L, ops.get("BufferAppend"), ops.toString());
        assertTrue(ops.get("BufferRead") >= 20, ops.toString());
        assertEquals(java.util.Set.of("BufferAppend", "BufferRead"), ops.keySet(), "no whole-entry read or write");
    }

    @Test
    void aSubscriberPollsOnThePrimaryWithoutTheWholeTopic() {
        String name = "poll-" + UUID.randomUUID();
        ReliableTopic<String> topic = legio.memberTopic(name, 100);
        IntStream.range(0, 100).forEach(i -> topic.publish("m" + i));
        OPERATIONS.clear();
        ReliableTopic<String>.Subscription subscription =
                legio.<String>memberTopic(name, 100).subscribe("s");
        List<String> got = new ArrayList<>();
        for (String m = subscription.poll(); m != null; m = subscription.poll()) {
            got.add(m);
        }
        assertEquals(IntStream.range(0, 100).mapToObj(i -> "m" + i).toList(), got);
        // the topic is only read by sequence on its primary; Get, PutIfAbsent and ReplaceIf touch the
        // subscriber's cursor, an entry of 8 bytes of its own
        assertEquals(
                Map.of("BufferRead", 103L, "Get", 102L, "PutIfAbsent", 1L, "ReplaceIf", 100L),
                operations(),
                "no whole-topic read nor compare-and-set");
    }

    @Test
    void aQueuePollsOnThePrimaryWithoutTheWholeQueue() {
        String name = "queue-" + UUID.randomUUID();
        var queue = legio.<String>memberQueue(name, 100);
        IntStream.range(0, 100).forEach(i -> queue.offer("e" + i));
        OPERATIONS.clear();
        var other = legio.<String>memberQueue(name, 100);
        assertEquals(100, other.size());
        assertEquals("e0", other.peek());
        List<String> got = new ArrayList<>();
        for (String e = other.poll(); e != null; e = other.poll()) {
            got.add(e);
        }
        assertEquals(IntStream.range(0, 100).mapToObj(i -> "e" + i).toList(), got);
        assertEquals(
                Map.of("BufferPoll", 101L, "BufferRead", 3L), operations(), "no whole-entry read nor compare-and-set");
    }
}
