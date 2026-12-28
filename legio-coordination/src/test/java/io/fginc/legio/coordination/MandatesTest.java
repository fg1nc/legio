package io.fginc.legio.coordination;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.engine.EngineHost;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class MandatesTest {
    private static final class Slot implements EngineHost.Registry {
        private byte[] value;
        private boolean active;

        @Override
        public byte[] read(String key) {
            return value;
        }

        @Override
        public boolean compareAndSet(String key, byte[] expected, byte[] next, boolean pending) {
            if (!Arrays.equals(expected, value)) return false;
            value = next;
            active = pending;
            return true;
        }

        @Override
        public List<String> keys(boolean activeOnly) {
            return value == null || (activeOnly && !active) ? List.of() : List.of("job");
        }
    }

    @Test
    void transferIsExclusiveAndFencesProgressAndFinalPublicationEvenAfterReturn() {
        var slot = new Slot();
        var c = new Mandates(slot, "C");
        var d = new Mandates(slot, "D");
        var first = c.create("job", "plan", new byte[] {0});
        assertNull(d.create("job", "other", new byte[] {1}));
        var progress = c.publish(first, new byte[] {2}, false);
        assertNull(d.claim(first, first.checkpoint()));
        var second = d.claim(progress, progress.checkpoint());
        assertEquals(2L, second.mandate());
        assertArrayEquals(new byte[] {2}, second.checkpoint());
        assertEquals(List.of("job"), d.ids(true));
        assertNull(c.claim(progress, progress.checkpoint()));
        assertNull(c.publish(progress, new byte[] {3}, false));
        assertNull(c.publish(progress, new byte[] {4}, true));
        assertNull(c.publish(second, new byte[] {5}, true));
        var third = c.claim(second, second.checkpoint());
        assertEquals(3L, third.mandate());
        assertNull(c.publish(first, new byte[] {6}, true));
        var end = c.publish(third, new byte[] {7}, true);
        assertNull(d.claim(end, end.checkpoint()));
        assertNull(c.publish(end, new byte[] {8}, false));
        assertArrayEquals(new byte[] {7}, d.read("job").checkpoint());
        assertTrue(c.ids(true).isEmpty());
        assertEquals(List.of("job"), c.ids(false));
        assertFalse(c.forget(third), "the record changed since");
        assertTrue(d.forget(end));
        assertNull(c.read("job"));
        assertTrue(c.ids(false).isEmpty());
        assertNull(c.publish(third, new byte[] {9}, true));
        assertEquals(1L, c.create("job", "another plan", new byte[] {1}).mandate());
    }
}
