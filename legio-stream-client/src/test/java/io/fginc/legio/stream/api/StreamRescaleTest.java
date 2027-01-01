package io.fginc.legio.stream.api;

import static io.fginc.legio.stream.api.StreamSubtask.readNullable;
import static io.fginc.legio.stream.api.StreamSubtask.writeNullable;
import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Serializer;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class StreamRescaleTest {
    private static final Serializer INTS = new Serializer() {
        public byte[] toBytes(Object value) {
            return ByteBuffer.allocate(4).putInt((Integer) value).array();
        }

        public Object fromBytes(byte[] bytes) {
            return ByteBuffer.wrap(bytes).getInt();
        }
    };
    private static final StreamPlan SOURCE = new StreamPlan(
            TopicStreamSource.of("input", 128),
            WatermarkStrategy.none(),
            List.of(new StreamPlan.SinkStep(TopicStreamSink.of("output", 128))));
    private static final StreamPlan KEYS = SOURCE.then(new StreamPlan.KeyBy(value -> value));
    private static final StreamPlan.ProcessStep PROCESS = new StreamPlan.ProcessStep(new KeyedProcessFunction<>() {
        @Override
        public void process(Object key, Object element, Context<Object, Object> ctx) {
            ctx.state("value").update(element);
            ctx.registerTimer(42);
            ctx.registerTimer(47);
        }

        @Override
        public void onTimer(Object key, long time, Context<Object, Object> ctx) {
            assertEquals(2 * (Integer) key, ctx.state("value").value());
            ctx.emit(key);
        }
    });

    @Test
    void splitPositionsAndEndMarkersSurviveAndPreparedWritesStayBehind() throws Exception {
        byte[] left = snapshot("left", new byte[] {9, 8}, null, 1);
        byte[] right = snapshot("right", null, null, 1);
        for (int i = 0; i < 3; i++) {
            var bytes = StreamRescale.restore(SOURCE, 0, i, 3, List.of(left, right));
            try (var in = new BoundedInput(bytes)) {
                assertEquals(StreamSubtask.VERSION, in.readInt());
                assertEquals(2, in.readInt());
                assertEquals("left", in.readUTF());
                assertFalse(in.readBoolean());
                assertArrayEquals(new byte[] {9, 8}, readNullable(in));
                assertEquals(1234, in.readLong());
                assertEquals("right", in.readUTF());
                assertTrue(in.readBoolean());
                assertNull(readNullable(in));
                assertEquals(1234, in.readLong());
                assertEquals(1, in.readInt());
                assertEquals(0, in.readInt());
                assertFalse(in.readBoolean());
                assertEquals(0, in.remaining());
            }
        }
        assertThrows(IOException.class, () -> StreamRescale.restore(SOURCE, 0, 0, 1, List.of(left, left)));
    }

    @Test
    void keyStateAndTimersFollowTheSameRouteAcrossScaleOutAndScaleIn() throws Exception {
        var plan = KEYS.then(PROCESS);
        var original = process(new ArrayList<>());
        for (int k = 0; k < 100; k++) original.element(INTS.toBytes(k), k * 2, 1);
        List<byte[]> images = List.of(snapshot(null, null, bytes(original::snapshot), 0));
        for (int size : List.of(5, 3, 1)) {
            var next = new ArrayList<byte[]>();
            var seen = new HashSet<Integer>();
            for (int i = 0; i < size; i++) {
                byte[] result = StreamRescale.restore(plan, 1, i, size, images);
                next.add(result);
                var fired = new ArrayList<Integer>();
                var restored = process(fired);
                restored.restore(new BoundedInput(keyed(result, 0)));
                restored.watermark(41);
                assertTrue(fired.isEmpty());
                restored.watermark(42);
                for (int key : fired) {
                    assertEquals(i, StreamRescale.route(INTS.toBytes(key), size));
                    assertTrue(seen.add(key));
                }
                List<Integer> first = List.copyOf(fired);
                fired.clear();
                restored.watermark(50);
                assertEquals(first, fired);
            }
            assertEquals(100, seen.size());
            images = next;
        }
    }

    private static ProcessOperator process(List<Integer> fired) {
        return new ProcessOperator(PROCESS.function(), true, (value, time) -> fired.add((Integer) value), INTS, null);
    }

    @Test
    void sessionAccumulatorsMergeAfterRepartitionAndAlreadyFiredWindowsDoNotFireTwice() throws Exception {
        StreamPlan.WindowStep sessions = new StreamPlan.WindowStep(
                Windows.session(Duration.ofMillis(10)),
                25,
                StreamAggregator.of(
                        () -> 0, (a, e) -> (Integer) a + (Integer) e, (a, b) -> (Integer) a + (Integer) b, a -> a),
                TopicStreamSink.of("late", 32));
        StreamPlan plan = KEYS.then(sessions);
        List<byte[]> images = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            var w = window(sessions, new ArrayList<>());
            for (int k = 0; k < 40; k++) {
                var key = INTS.toBytes(k);
                if (StreamRescale.route(key, 2) != i) continue;
                w.element(key, 1, 0, 0);
                w.element(key, 2, 30, 0);
                w.element(key, 4, 45, 0);
            }
            w.advance(i == 0 ? 11 : 17);
            images.add(snapshot(null, null, bytes(w::snapshot), 1));
        }
        var seen = new HashSet<Object>();
        for (int i = 0; i < 3; i++) {
            byte[] result = StreamRescale.restore(plan, 1, i, 3, images);
            byte[] state = keyed(result, 1);
            assertEquals(11, ByteBuffer.wrap(state).getLong());
            var emitted = new ArrayList<Object>();
            var restored = window(sessions, emitted);
            restored.restore(new BoundedInput(state));
            for (int k = 0; k < 40; k++) {
                var key = INTS.toBytes(k);
                if (StreamRescale.route(key, 3) == i) restored.element(key, 8, 38, 0);
            }
            restored.advance(53);
            assertTrue(emitted.isEmpty());
            restored.advance(54);
            for (Object value : emitted) {
                var window = (WindowResult<?, ?>) value;
                assertTrue(seen.add(window.key()));
                assertEquals(new WindowResult<>(window.key(), 30, 55, 14), window);
            }
        }
        assertEquals(40, seen.size());
    }

    private static WindowOperator window(StreamPlan.WindowStep step, List<Object> out) {
        return new WindowOperator(step, (value, time) -> out.add(value), null, new AtomicLong(), INTS);
    }

    @Test
    void invalidVersionsCountsTruncationOrWrongShapeFailBeforeOpeningWriters() throws Exception {
        byte[] valid = snapshot("split", new byte[] {1, 2}, null, 1);
        for (int length = 0; length < valid.length; length++) {
            byte[] partial = Arrays.copyOf(valid, length);
            assertThrows(IOException.class, () -> StreamRescale.restore(SOURCE, 0, 0, 1, List.of(partial)));
        }
        var extra = Arrays.copyOf(valid, valid.length + 1);
        assertThrows(IOException.class, () -> StreamRescale.restore(SOURCE, 0, 0, 1, List.of(extra)));
        for (int offset : List.of(0, 4, 16)) {
            byte[] corrupt = valid.clone();
            ByteBuffer.wrap(corrupt).putInt(offset, Integer.MAX_VALUE);
            assertThrows(IOException.class, () -> StreamRescale.restore(SOURCE, 0, 0, 1, List.of(corrupt)));
        }
        assertThrows(IOException.class, () -> StreamRescale.restore(SOURCE, 0, 0, 1, List.of()));
        assertThrows(
                IOException.class,
                () -> StreamRescale.restore(SOURCE, 0, 0, 1, List.of(snapshot(null, null, null, 2))));
        assertThrows(IOException.class, () -> StreamRescale.restore(KEYS.then(PROCESS), 1, 0, 1, List.of(valid)));
        assertThrows(
                IOException.class,
                () -> StreamRescale.restore(KEYS.then(PROCESS), 1, 0, 1, List.of(snapshot(null, null, null, 0))));
    }

    @Test
    void misplacedKeysAndOrphanTimersCannotSilentlyChangeOwner() throws Exception {
        var proc = process(new ArrayList<>());
        var key = INTS.toBytes(0);
        proc.element(key, 0, 1);
        byte[] entry = snapshot(null, null, bytes(proc::snapshot), 0);
        var plan = KEYS.then(PROCESS);
        assertThrows(IOException.class, () -> StreamRescale.restore(plan, 1, 0, 1, List.of(entry, entry)));
        byte[] corrupted = bytes(proc::snapshot);
        corrupted[corrupted.length - 1] = 3;
        assertThrows(
                IOException.class,
                () -> StreamRescale.restore(plan, 1, 0, 1, List.of(snapshot(null, null, corrupted, 0))));
    }

    private static byte[] snapshot(String split, byte[] position, byte[] state, int sinks) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(StreamSubtask.VERSION);
            out.writeInt(split == null ? 0 : 1);
            if (split != null) {
                out.writeUTF(split);
                out.writeBoolean(position == null);
                writeNullable(out, position);
                out.writeLong(1234L);
            }
            out.writeInt(sinks);
            for (int i = 0; i < sinks; i++) {
                out.writeInt(1);
                out.writeLong(1);
                writeNullable(out, new byte[] {4, 5});
            }
            out.writeBoolean(state != null);
            if (state != null) out.write(state);
        }
        return bytes.toByteArray();
    }

    private interface Writing {
        void to(DataOutputStream out) throws IOException;
    }

    private static byte[] bytes(Writing snapshot) throws IOException {
        var bytes = new ByteArrayOutputStream();
        snapshot.to(new DataOutputStream(bytes));
        return bytes.toByteArray();
    }

    private static byte[] keyed(byte[] snapshot, int sinks) throws IOException {
        try (var in = new BoundedInput(snapshot)) {
            assertEquals(StreamSubtask.VERSION, in.readInt());
            assertEquals(0, in.readInt());
            assertEquals(sinks, in.readInt());
            for (int i = 0; i < sinks; i++) assertEquals(0, in.readInt());
            assertTrue(in.readBoolean());
            return in.readAllBytes();
        }
    }
}
