package io.fginc.legio.compute;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.compute.protocol.ComputeScheduling;
import io.fginc.legio.compute.protocol.ComputeScheduling.Limit;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ApplicationSlotsTest {
    private static final ComputeScheduling POLICY = new ComputeScheduling(
            Map.of("east", "closing", "west", "closing", "south", "background"),
            Map.of("closing", new Limit(2, 1), "background", new Limit(0, 2)),
            2);

    @Test
    void quotasSpanCallersAndDoNotBlockOtherApplications() {
        var pool = new ApplicationSlots(2, POLICY);
        Runnable first = () -> {};
        Runnable second = () -> {};
        Runnable other = () -> {};
        assertSame(first, pool.acquire("east", "a", first));
        assertNull(pool.acquire("west", "b", second));
        assertFalse(pool.available("west"), "the quota they share is used up");
        assertTrue(pool.available("south"));
        assertTrue(pool.available("unmapped"));
        assertSame(other, pool.acquire("south", "c", other));
        assertFalse(pool.available("unmapped"), "no slot left");
        assertNull(pool.release("south"));
        assertSame(second, pool.release("east"));
        assertNull(pool.release("west"));
    }

    @Test
    void ageingGivesBackgroundWorkATurnUnderSustainedPressure() {
        var pool = new ApplicationSlots(1, POLICY);
        Runnable urgent = () -> {};
        Runnable background = () -> {};
        assertSame(urgent, pool.acquire("east", "a", urgent));
        assertNull(pool.acquire("south", "b", background));
        for (int i = 0; i < 4; i++) {
            assertNull(pool.acquire("east", "a", urgent));
            assertSame(urgent, pool.release("east"));
        }
        assertNull(pool.acquire("east", "a", urgent));
        assertSame(background, pool.release("east"));
        assertSame(urgent, pool.release("south"));
        assertNull(pool.release("east"));
    }

    @Test
    void defaultsPreserveJobRotationIncludingResumptions() {
        var options = LegioConfig.builder().build().options();
        var pool = new ApplicationSlots(1, options.get(ComputeScheduling.POLICY));
        Runnable job = () -> {};
        Runnable resumed = () -> {};
        assertSame(job, pool.acquire("a", "batch", job));
        assertNull(pool.acquire("a", "batch", job));
        assertNull(pool.acquire("a", "batch", job));
        assertNull(pool.acquire("b", null, resumed));
        assertSame(job, pool.release("a"));
        assertSame(resumed, pool.release("a"));
        assertSame(job, pool.release("b"));
        assertNull(pool.release("a"));
    }

    @Test
    void rejectsUnreachableOrUnknownApplications() {
        assertThrows(IllegalArgumentException.class, () -> new Limit(1, 0));
        assertThrows(IllegalArgumentException.class, () -> new ComputeScheduling(Map.of(), Map.of(), 0));
        assertThrows(IllegalArgumentException.class, () -> new ComputeScheduling(Map.of("a", "unknown"), Map.of(), 1));
    }
}
