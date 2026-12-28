package io.fginc.legio.compute;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.engine.Compute;
import io.fginc.legio.spi.Clock;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class TaskMonitorTest {
    @Test
    void retainsOnlyBoundedRecentHistoryAndPrioritizesRunningTasks() {
        var clock = new Clock() {
            long now;

            public long millis() {
                return now / 1_000_000;
            }

            public long nanos() {
                return now;
            }
        };
        var monitor = new TaskMonitor(clock);
        var context = new Compute.Context("work", "CALL", -1, 1);
        var active = monitor.begin(context, "caller", 1, 0);
        for (int id = 1; id < 100; id++) {
            monitor.begin(context, "caller", 1, id).finish(false, null, 0);
        }
        var snapshot = monitor.snapshot();
        assertEquals(TaskMonitor.LIMIT, snapshot.size());
        assertEquals("RUNNING", snapshot.getFirst().state());
        assertEquals(99, snapshot.get(1).task());
        assertEquals(0, snapshot.get(1).resultBytes());
        clock.now += Duration.ofMinutes(10).toNanos();
        assertEquals(1, monitor.snapshot().size());
        active.finish(true, null, -1);
        assertEquals(clock.now, monitor.snapshot().getFirst().durationNanos());
        clock.now *= 2;
        assertTrue(monitor.snapshot().isEmpty());
    }
}
