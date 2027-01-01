package io.fginc.legio.stream.api;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.spi.Serializer;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** The windows of one keyed subtask, driven by hand: elements, then watermarks or clock ticks. */
class StreamWindowOperatorTest {

    private final Serializer serializer = new DefaultSerializer(List.of(), Map.of(), false);
    private final List<String> fired = new ArrayList<>();
    private final AtomicLong late = new AtomicLong();

    private WindowOperator operator(Windows windows, long lateness) {
        return new WindowOperator(
                new StreamPlan.WindowStep(windows, lateness, sum(), null),
                (value, time) -> {
                    WindowResult<?, ?> r = (WindowResult<?, ?>) value;
                    fired.add(r.key() + "[" + r.start() + "," + r.end() + ")=" + r.value() + "@" + time);
                },
                null,
                late,
                serializer);
    }

    @SuppressWarnings("unchecked")
    private static StreamAggregator<Object, Object, Object> sum() {
        StreamAggregator<Long, Long, Long> sum = StreamAggregator.of(() -> 0L, Long::sum, Long::sum, s -> s);
        return (StreamAggregator<Object, Object, Object>) (StreamAggregator<?, ?, ?>) sum;
    }

    private void add(WindowOperator op, String key, long value, long time) throws Exception {
        op.element(serializer.toBytes(key), value, time, 0);
    }

    @Test
    void tumblingWindowsFireOnceTheWatermarkPassesTheirEnd() throws Exception {
        WindowOperator op = operator(Windows.tumbling(Duration.ofMillis(10)), 0);
        add(op, "a", 1, 3);
        add(op, "a", 2, 9);
        add(op, "b", 5, 4);
        add(op, "a", 4, 12);
        op.advance(8);
        assertEquals(List.of(), fired);
        op.advance(9);
        assertEquals(
                List.of("a[0,10)=3@9", "b[0,10)=5@9"), fired.stream().sorted().toList());
        fired.clear();
        op.advance(100);
        assertEquals(List.of("a[10,20)=4@19"), fired);
    }

    @Test
    void slidingWindowsHoldEachElementInSizeOverSlideWindows() throws Exception {
        WindowOperator op = operator(Windows.sliding(Duration.ofMillis(10), Duration.ofMillis(5)), 0);
        add(op, "a", 1, 7);
        op.advance(Long.MAX_VALUE - 1);
        assertEquals(List.of("a[0,10)=1@9", "a[5,15)=1@14"), fired);
    }

    @Test
    void sessionsMergeWhenAnElementBridgesTheGap() throws Exception {
        WindowOperator op = operator(Windows.session(Duration.ofMillis(10)), 0);
        add(op, "a", 1, 0);
        add(op, "a", 2, 15);
        add(op, "a", 4, 8);
        op.advance(20);
        assertEquals(List.of(), fired, "the session [0, 25) is still open");
        add(op, "a", 8, 60);
        op.advance(24);
        assertEquals(List.of("a[0,25)=7@24"), fired);
        op.advance(1000);
        assertEquals(List.of("a[0,25)=7@24", "a[60,70)=8@69"), fired);
    }

    @Test
    void anElementWithinTheAllowedLatenessFiresItsWindowAgain() throws Exception {
        WindowOperator op = operator(Windows.tumbling(Duration.ofMillis(10)), 20);
        add(op, "a", 1, 5);
        op.advance(15);
        add(op, "a", 2, 6);
        op.advance(29);
        add(op, "a", 4, 7);
        assertEquals(List.of("a[0,10)=1@9", "a[0,10)=3@9"), fired);
        assertEquals(1, late.get(), "after watermark 29 the window [0, 10) is dropped");
    }

    @Test
    void lateElementsAreCountedAndGoToTheirSink() throws Exception {
        List<Object> lateOnes = new ArrayList<>();
        StreamSubtask.SinkHandle sink = new StreamSubtask.SinkHandle(null);
        sink.writer = new StreamSink.Writer<>() {
            @Override
            public void write(Object element) {
                lateOnes.add(element);
            }

            @Override
            public byte[] prepare(long checkpoint) {
                return new byte[0];
            }

            @Override
            public void commit(long checkpoint, byte[] prepared) {}
        };
        WindowOperator op = new WindowOperator(
                new StreamPlan.WindowStep(Windows.tumbling(Duration.ofMillis(10)), 0, sum(), null),
                (value, time) -> {},
                sink,
                late,
                serializer);
        op.advance(50);
        add(op, "a", 7, 3);
        assertEquals(List.of(7L), lateOnes);
        assertEquals(1, late.get());
    }

    @Test
    void processingTimeWindowsFollowTheClock() throws Exception {
        WindowOperator op = operator(Windows.tumbling(Duration.ofMillis(10)).onProcessingTime(), 0);
        op.element(serializer.toBytes("a"), 1L, Long.MIN_VALUE, 103);
        op.element(serializer.toBytes("a"), 2L, 5, 104);
        assertEquals(109, op.nextDue());
        op.advance(108);
        assertEquals(List.of(), fired);
        op.advance(109);
        assertEquals(List.of("a[100,110)=3@109"), fired);
    }

    @Test
    void aSnapshotRestoresOpenWindows() throws Exception {
        WindowOperator op = operator(Windows.tumbling(Duration.ofMillis(10)), 0);
        add(op, "a", 1, 3);
        add(op, "b", 2, 13);
        ByteArrayOutputStream snapshot = new ByteArrayOutputStream();
        op.snapshot(new DataOutputStream(snapshot));

        WindowOperator restored = operator(Windows.tumbling(Duration.ofMillis(10)), 0);
        restored.restore(new DataInputStream(new ByteArrayInputStream(snapshot.toByteArray())));
        add(restored, "a", 4, 5);
        restored.advance(100);
        assertEquals(List.of("a[0,10)=5@9", "b[10,20)=2@19"), fired);
    }

    /** An out-of-order element that falls inside a session still open (not fired) must be counted in it. */
    @Test
    void anElementInsideAnOpenSessionIsNotLate() throws Exception {
        WindowOperator op = operator(Windows.session(Duration.ofMillis(10)), 0);
        add(op, "a", 1, 0);
        add(op, "a", 2, 8);
        add(op, "a", 4, 16);
        add(op, "a", 8, 24); // the session is [0, 34)
        op.advance(20); // the watermark is inside the session: nothing fired, nothing dropped
        assertEquals(List.of(), fired);
        add(op, "a", 16, 5); // 5 is inside [0, 34), which has not fired
        op.advance(1000);
        assertEquals(0, late.get(), "late elements");
        assertEquals(List.of("a[0,34)=31@33"), fired);
    }

    /** The same late element is dropped before a checkpoint and after a restore from it. */
    @Test
    void aRestoredOperatorStillDropsLateElements() throws Exception {
        WindowOperator op = operator(Windows.tumbling(Duration.ofMillis(10)), 0);
        add(op, "a", 1, 3);
        add(op, "a", 2, 25);
        op.advance(15); // [0, 10) fires and is dropped
        assertEquals(List.of("a[0,10)=1@9"), fired);
        ByteArrayOutputStream snapshot = new ByteArrayOutputStream();
        op.snapshot(new DataOutputStream(snapshot));
        add(op, "a", 4, 4); // late: dropped and counted
        assertEquals(1, late.get());
        op.advance(16);
        assertEquals(List.of("a[0,10)=1@9"), fired, "without failure, [0, 10) fires once");

        fired.clear();
        late.set(0);
        WindowOperator restored = operator(Windows.tumbling(Duration.ofMillis(10)), 0);
        restored.restore(new DataInputStream(new ByteArrayInputStream(snapshot.toByteArray())));
        add(restored, "a", 4, 4); // the same element read again after the restore, before the first watermark
        restored.advance(16); // the watermark the source sends again
        assertEquals(List.of(), fired, "[0, 10) fired before the checkpoint: it must not fire again");
        assertEquals(1, late.get(), "late elements after the restore");
    }
}
