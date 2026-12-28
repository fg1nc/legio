package io.fginc.legio.internal.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.MapTraffic.Histogram;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class TrafficMeterTest {
    @Test
    void noTrafficFailuresHighLoadAndExpiryAreDifferent() {
        var clock = new AtomicLong();
        var meter = new TrafficMeter(clock::get);
        var idle = meter.sample("a", 1);
        assertEquals(0, idle.javaReads().samples());
        assertTrue(Double.isNaN(idle.javaReads().percentileMs(99)));
        for (int i = 0; i < 10_000; i++) meter.record(false, false, 1_000_000L, false);
        meter.record(true, true, 80_000_000, true);
        var first = meter.sample("a", 1);
        assertEquals(10_000, first.javaReads().samples());
        assertEquals(1, first.httpWrites().errors());
        assertTrue(Double.isNaN(first.httpWrites().percentileMs(50)));
        clock.set(29_999_999_999L);
        meter.record(true, false, 2_000_000, false);
        assertEquals(first.javaReads(), meter.sample("a", 1).javaReads());
        clock.incrementAndGet();
        var current = meter.sample("a", 1);
        assertEquals(0, current.javaReads().samples());
        assertEquals(0, current.httpWrites().errors());
        assertEquals(1, current.httpReads().samples());
        meter.record(false, false, 100, false);
        assertEquals(1, meter.sample("a", 1).javaReads().samples());
    }

    @Test
    void weightedRanksUseAllSuccessfulCalls() {
        var fast = new TrafficMeter(() -> 0);
        var slow = new TrafficMeter(() -> 0);
        for (int i = 0; i < 98; i++) fast.record(false, false, 1_000_000, false);
        for (int i = 0; i < 2; i++) slow.record(true, false, 300_000_000, false);
        slow.record(true, false, 1, true);
        var combined = Histogram.merge(
                List.of(fast.sample("a", 1).javaReads(), slow.sample("b", 2).httpReads()));
        assertEquals(100, combined.samples());
        assertEquals(1, combined.errors());
        assertEquals(1, combined.percentileMs(50), .032);
        assertEquals(1, combined.percentileMs(95), .032);
        assertEquals(300, combined.percentileMs(99), 9.4);
    }

    @Test
    void bucketUpperEdgeCoversPowersOfTwoAndLongDurations() {
        for (int power = 0; power < 45; power++) {
            for (long duration : new long[] {(1L << power) - 1, 1L << power, (1L << power) + 1}) {
                var meter = new TrafficMeter(() -> 0);
                meter.record(false, false, duration, false);
                double estimate = meter.sample("a", 1).javaReads().percentileMs(50) * 1_000_000;
                assertTrue(
                        estimate >= duration - .001 && estimate <= duration * 1.03125 + .001,
                        duration + " => " + estimate);
            }
        }
        var meter = new TrafficMeter(() -> 0);
        meter.record(false, true, Long.MAX_VALUE, false);
        assertEquals(1, meter.sample("a", 1).javaWrites().samples());
    }
}
