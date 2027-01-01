package io.fginc.legio.stream.api;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class StreamArchiveTest {
    private static StreamPlan plan(String name, StreamSink<Object> output) {
        return new StreamPlan(
                TopicStreamSource.of(name, 32), WatermarkStrategy.none(), List.of(new StreamPlan.SinkStep(output)));
    }

    private static StreamSavepoint archive(StreamPlan plan) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(StreamSubtask.VERSION);
            out.writeInt(1);
            out.writeUTF("input");
            out.writeBoolean(false);
            out.writeInt(8);
            out.writeLong(31);
            out.writeLong(123);
            out.writeInt(1);
            out.writeInt(0);
            out.writeBoolean(false);
        }
        var state = new StreamEngine.Saved(9, JavaStreamRuntime.encode(plan), List.of(List.of(bytes.toByteArray())));
        return StreamSavepoint.from("original", "v1", state, plan);
    }

    @Test
    void neverLoadsAnotherPlanOrSilentlyDropsAnInput() throws Exception {
        var plan = plan("input", TopicStreamSink.of("output", 128));
        var bytes = archive(plan).toBytes();
        var point = StreamSavepoint.fromBytes(bytes);
        assertEquals(9, point.checkpoint());
        assertEquals("original", point.job());
        assertEquals("v1", point.schema());
        assertThrows(IOException.class, () -> StreamSavepoint.fromBytes(Arrays.copyOf(bytes, bytes.length - 1)));
        assertThrows(
                IllegalArgumentException.class,
                () -> point.apply(plan("different", TopicStreamSink.of("output", 128)), "v1"));
        assertThrows(IllegalArgumentException.class, () -> point.apply(plan, "v2"));
        var restored = point.apply(plan, "v1");
        assertThrows(IOException.class, () -> StreamRescale.validateSplits(restored, List.of()));
        StreamRescale.validateSplits(restored, List.of(new StreamRuntime.Split("input", List.of(), new byte[0])));
        bytes[0]++;
        assertNotEquals(bytes[0], point.toBytes()[0]);
    }

    @Test
    void oldFileTransactionsDoNotBelongToANewJob() throws Exception {
        var plan = plan("input", FileStreamSink.of("dest"));
        var point = archive(plan);
        assertThrows(IllegalArgumentException.class, () -> point.apply(plan, "v1"));
    }
}
