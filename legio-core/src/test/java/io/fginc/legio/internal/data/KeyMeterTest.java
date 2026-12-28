package io.fginc.legio.internal.data;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.spi.Clock;
import org.junit.jupiter.api.Test;

class KeyMeterTest {
    private long now;
    private final KeyMeter meter = new KeyMeter(new Clock() {
        public long millis() {
            return now / 1_000_000;
        }

        public long nanos() {
            return now;
        }
    });

    @Test
    void leasesAreBoundedRenewableAndIndependent() {
        byte[] key = {0};
        var first = meter.sample("a", 1, "m", key);
        for (byte i = 1; i < 8; i++) assertNotNull(meter.sample("a", 1, "m", new byte[] {i}));
        assertNull(meter.sample("a", 1, "other", key));
        meter.primary("m", key, false);
        meter.primary("other", key, true);
        meter.backup("m", new byte[] {1});
        now = 6_000_000_000L;
        var next = meter.sample("a", 1, "m", key);
        assertEquals(first.series(), next.series());
        assertEquals(1, next.reads());
        assertEquals(0, next.writes());
        assertEquals(0, next.backups());
        now = 9_000_000_000L;
        meter.expire();
        assertNotNull(meter.sample("a", 1, "other", key));
        assertEquals(first.series(), meter.sample("a", 1, "m", key).series());
        now = 18_000_000_000L;
        var restarted = meter.sample("a", 1, "m", key);
        assertNotEquals(first.series(), restarted.series());
        assertEquals(0, restarted.reads());
    }
}
