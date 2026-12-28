package io.fginc.legio.stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.Events.Event;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class StreamJobStateTest {

    @Test
    void aStateReadsBackAsWritten() {
        var required = Set.of(new Capability("stream.topic", 2));
        StreamJobState state = StreamJobState.start(
                        "clicks", "m1", "t1", 1000, 10, required, new int[] {2, 3}, 300, 5000)
                .deployed(
                        1,
                        0,
                        List.of(List.of("m1", "m2"), List.of("m1", "m2", "m3")),
                        Map.of("s0", 1, "s1", 0),
                        Map.of("m1", 1L, "m2", 2L, "m3", 3L),
                        20)
                .withStatus(StreamJobState.Status.RESTARTING, "boom", 30);
        StreamJobState read = StreamJobState.decode(state.encode());
        assertEquals("clicks", read.name());
        assertEquals(StreamJobState.Status.RESTARTING, read.status());
        assertEquals("boom", read.error());
        assertEquals(1, read.generation());
        assertArrayEquals(new int[] {2, 3}, read.parallelism());
        assertEquals(required, read.requirements());
        assertEquals(state.placement(), read.placement());
        assertEquals(state.assignment(), read.assignment());
        assertEquals(state.attempts(), read.attempts());
        assertTrue(read.assigned(1, 2, "m3", 3L));
        org.junit.jupiter.api.Assertions.assertFalse(read.assigned(1, 2, "m3", 4L));
        assertEquals(5, read.subtasks());
        assertEquals(300, read.checkpointInterval());
        assertEquals(5000, read.checkpointTimeout());
        assertTrue(read.checkpointing());
        assertTrue(state.encode().length < 300, "a state stays small: " + state.encode().length);
    }

    @Test
    void eventsReadBackInOrder() {
        Events.Writer writer = new Events.Writer();
        writer.element(new byte[] {1}, new byte[] {2, 3}, 42);
        writer.element(null, new byte[0], Long.MIN_VALUE);
        writer.mark(Events.WATERMARK, 41);
        writer.mark(Events.BARRIER, 7);
        writer.mark(Events.IDLE, 0);
        writer.mark(Events.END, 0);
        assertEquals(2, writer.elements());
        List<Event> events = Events.decode(writer.take());
        assertEquals(0, writer.count());
        assertEquals(6, events.size());
        assertArrayEquals(new byte[] {2, 3}, events.get(0).value());
        assertEquals(42, events.get(0).time());
        assertNull(events.get(1).key());
        assertEquals(Events.WATERMARK, events.get(2).kind());
        assertEquals(41, events.get(2).time());
        assertEquals(Events.BARRIER, events.get(3).kind());
        assertEquals(7, events.get(3).time());
        assertEquals(Events.IDLE, events.get(4).kind());
        assertEquals(Events.END, events.get(5).kind());
    }

    @Test
    void keysRouteToTheSameSubtaskEveryTime() {
        byte[] key = {9, 8, 7};
        int first = Subtask.route(key, 5);
        for (int i = 0; i < 10; i++) {
            assertEquals(first, Subtask.route(key.clone(), 5));
        }
        int[] counts = new int[4];
        for (int i = 0; i < 4000; i++) {
            counts[Subtask.route(Integer.toString(i).getBytes(java.nio.charset.StandardCharsets.UTF_8), 4)]++;
        }
        for (int count : counts) {
            assertTrue(count > 800, java.util.Arrays.toString(counts));
        }
    }
}
