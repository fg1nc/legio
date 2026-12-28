package io.fginc.legio.compute;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.compute.protocol.BatchProgress;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Clock;
import java.io.IOException;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class BatchProgressTest {
    @Test
    void evictsTheOldestBatchAndExpiresAfterTheLastPacket() throws IOException {
        var clock = new Clock() {
            long now;

            public long millis() {
                return now / 1_000_000;
            }

            public long nanos() {
                return now;
            }
        };
        var counters = new BatchProgress(clock);
        for (int i = 0; i < 64; i++) counters.record("batch-" + i, 8, 1, 200);
        clock.now = Duration.ofMinutes(1).toNanos();
        counters.record("batch-0", 4, 2, 100);
        counters.record("batch-64", 8, 0, 100);
        try (var in = new BoundedInput(counters.snapshot())) {
            assertEquals(64, in.readInt());
            assertEquals("batch-64", in.readUTF());
            in.skipNBytes(24);
            assertEquals("batch-0", in.readUTF());
            assertEquals(12, in.readLong());
            assertEquals(3, in.readLong());
            assertEquals(300, in.readLong());
        }
        clock.now = Duration.ofMinutes(10).toNanos();
        assertEquals(2, new BoundedInput(counters.snapshot()).readInt());
        clock.now = Duration.ofMinutes(11).toNanos();
        assertEquals(0, new BoundedInput(counters.snapshot()).readInt());
    }
}
