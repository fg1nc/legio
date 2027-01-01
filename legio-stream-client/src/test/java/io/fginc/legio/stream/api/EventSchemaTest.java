package io.fginc.legio.stream.api;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.stream.api.DeadLetters.Failure;
import io.fginc.legio.stream.api.EventSchema.Event;
import io.fginc.legio.stream.api.EventSchema.Rejected;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class EventSchemaTest {
    private static LegioNode node;
    private static JavaStreamRuntime runtime;

    @BeforeAll
    static void start() throws InterruptedException {
        int port = TestPorts.free(1)[0];
        node = LegioNode.start(LegioConfig.builder()
                .clusterName(UUID.randomUUID().toString())
                .multicast(false)
                .persistIdentity(false)
                .port(port)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .seeds("127.0.0.1:" + port)
                .banner(false)
                .partitionCount(7)
                .build());
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!node.isReady()) {
            if (System.nanoTime() > until) fail("Member startup timed out");
            Thread.sleep(25);
        }
        var context = MemberContext.of(node);
        runtime = new JavaStreamRuntime(node, context.serializer(), context.clock());
    }

    @AfterAll
    static void close() {
        if (node != null) node.close();
    }

    private static void run(DataStream<?> stream) throws Exception {
        byte[] code = JavaStreamRuntime.encode(stream.plan);
        var split = runtime.splits(code).getFirst();
        try (var logic =
                runtime.open(new SubtaskId("check", 0, 0), code, new int[] {1}, List.of(split.bytes()), -1, null)) {
            logic.poll(Duration.ofMillis(20), new StreamRuntime.Output() {
                @Override
                public void emit(byte[] key, byte[] value, long time) {
                    fail("Unexpected keyed output");
                }

                @Override
                public void watermark(long watermark) {}

                @Override
                public void idle() {}
            });
            logic.snapshot(1, OutputStream.nullOutputStream());
            logic.complete(1);
        }
    }

    private static DataStream<Event<String>> input(String topic) {
        return new Streams(node, MemberContext.of(node))
                .from(TopicStreamSource.<Event<String>>of(topic, 20), WatermarkStrategy.none());
    }

    @Test
    void migrationAndRejectionInTheSerializedPlan() throws Exception {
        var old = new Event<>("a", 1, 14L, "23");
        var current = new Event<>("b", 2, 12L, "12");
        var invalid = new Event<>("c", 2, 10L, "");
        var future = new Event<>("d", 3, 16L, "ignored");
        node.<Event<String>>memberTopic("orders", 20).publishAll(List.of(old, invalid, future, current));
        var schema = new EventSchema<String, Integer>(2, event -> {
            if (event.payload().isBlank()) throw new Rejected("EMPTY");
            return Integer.parseInt(event.payload()) * (event.version() == 1 ? 100 : 1);
        });
        var errors = new DeadLetters<String>("errors", 20);
        run(schema.apply(input("orders"), errors).to(TopicStreamSink.of("normalized", 20)));
        assertEquals(
                List.of(new Event<>("a", 2, 14L, 2300), new Event<>("b", 2, 12L, 12)),
                node.<Event<Integer>>memberTopic("normalized", 20).read(0, 20).messages());
        assertEquals(
                List.of(new Failure<>(invalid, 2, "EMPTY"), new Failure<>(future, 2, "UNSUPPORTED_VERSION")),
                errors.read(node, 0, 20).messages());
        assertEquals(1, errors.lag(node, 1));

        var replay = errors.replay(node, 0, 16, 17);
        var fix = new EventSchema<String, String>(3, Event::payload);
        var retried =
                new Streams(node, MemberContext.of(node)).from(replay, WatermarkStrategy.eventTime(Duration.ZERO));
        run(fix.apply(retried, errors).to(TopicStreamSink.of("repaired", 20)));
        assertEquals(
                List.of(future),
                node.<Event<String>>memberTopic("repaired", 20).read(0, 20).messages());
        assertEquals(2, errors.lag(node, 0));
    }

    @Test
    void unexpectedFailuresStopTheSubtask() {
        node.<Event<String>>memberTopic("unexpected", 20).publish(new Event<>("a", 1, 0L, "ok"));
        var schema = new EventSchema<String, String>(1, event -> {
            throw new IllegalStateException("dependency failed");
        });
        var errors = new DeadLetters<String>("unexpected-errors", 20);
        assertEquals(
                "dependency failed",
                assertThrows(IllegalStateException.class, () -> run(schema.apply(input("unexpected"), errors)))
                        .getMessage());
        assertEquals(0, errors.lag(node, 0));
    }

    private static Failure<String> failed(long t) {
        return new Failure<>(new Event<>("e" + t, 1, t, "payload"), 2, "INVALID");
    }

    private record Times(List<Long> times) implements StreamSource.Emitter<Event<String>> {
        @Override
        public void emit(Event<String> event) {
            fail("Missing event time");
        }

        @Override
        public void emit(Event<String> event, long time) {
            assertEquals(event.time(), time);
            times.add(time);
        }
    }

    @Test
    void replayIsFiniteAndResumesAfterLastSuccessfulEmission() throws Exception {
        var errors = new DeadLetters<String>("time-filter", 10);
        var log = errors.log(node);
        log.publishAll(List.of(failed(200), failed(120), failed(100), failed(90)));
        var replay = errors.replay(node, 0, 100, 200);
        var split = replay.splits(runtime).getFirst();
        log.publish(failed(110));
        byte[] position;
        try (var reader = replay.open(split, null, runtime)) {
            var times = new Times(new ArrayList<>() {
                @Override
                public boolean add(Long time) {
                    if (time == 100L) throw new IllegalStateException("sink");
                    return super.add(time);
                }
            });
            assertThrows(IllegalStateException.class, () -> reader.poll(Duration.ZERO, times));
            assertEquals(List.of(120L), times.times());
            position = reader.position();
            assertEquals(2L, ByteBuffer.wrap(position).getLong());
        }
        try (var resumed = replay.open(split, position, runtime)) {
            var times = new Times(new ArrayList<>());
            assertFalse(resumed.poll(Duration.ZERO, times));
            assertEquals(List.of(100L), times.times());
            assertEquals(4L, ByteBuffer.wrap(resumed.position()).getLong());
        }
        assertThrows(IllegalArgumentException.class, () -> replay.open(split, new byte[7], runtime));
    }

    @Test
    void expiryIsReportedBeforeEmittingAnything() throws Exception {
        var errors = new DeadLetters<String>("small", 2);
        var log = errors.log(node);
        log.publishAll(List.of(failed(1), failed(2)));
        var replay = errors.replay(node, 0, 0, 10);
        log.publish(failed(3));
        assertThrows(IllegalStateException.class, () -> errors.read(node, 0, 10));
        assertThrows(IllegalStateException.class, () -> errors.lag(node, 4));
        try (var reader = replay.open(replay.splits(runtime).getFirst(), null, runtime)) {
            var times = new Times(new ArrayList<>());
            assertThrows(IllegalStateException.class, () -> reader.poll(Duration.ZERO, times));
            assertTrue(times.times().isEmpty());
        }
    }
}
