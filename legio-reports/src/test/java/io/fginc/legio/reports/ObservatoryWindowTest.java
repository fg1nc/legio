package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class ObservatoryWindowTest {
    @Test
    void writeRatesIncludeFailuresButPercentilesOnlySuccessfulCalls() {
        var clock = new AtomicLong();
        var monitor = new Observatory(clock::get);
        for (int n = 1; n <= 100; n++) monitor.record(true, TimeUnit.MILLISECONDS.toNanos(n), false);
        for (int i = 0; i < 50; i++) monitor.record(true, TimeUnit.SECONDS.toNanos(20), true);
        String json = monitor.snapshot().toString();
        assertTrue(json.contains("\"write\":{\"count\":150,\"errors\":50,\"rate\":5.0,\"errorRate\":1.666"), json);
        assertTrue(json.contains("\"samples\":100,\"p50Ms\":50.0,\"p95Ms\":95.0,\"p99Ms\":99.0"), json);
        assertTrue(json.contains("\"read\":{\"count\":0,\"errors\":0,\"rate\":0.0"), json);
        clock.set(TimeUnit.SECONDS.toNanos(30));
        monitor.record(true, 1, true);
        String failed = monitor.snapshot().toString();
        assertTrue(failed.contains("\"write\":{\"count\":1,\"errors\":1"), failed);
        assertTrue(
                failed.endsWith(
                        "\"samples\":0,\"p50Ms\":null,\"p95Ms\":null,\"p99Ms\":null},\"reads\":0,\"p99Ms\":null}"),
                failed);
    }

    @Test
    void burstsDoNotCapRatesAndLongIdlePeriodsClearBothWindows() {
        var clock = new AtomicLong(-1234567L);
        var monitor = new Observatory(clock::get);
        for (int i = 0; i < 30000; i++) monitor.recordRead(i < 28976 ? 1_000_000L : 0L);
        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(29999));
        monitor.record(false, 10, true);
        String json = monitor.snapshot().toString();
        assertTrue(json.contains("\"read\":{\"count\":30001,\"errors\":1,\"rate\":1000.033"), json);
        assertTrue(json.endsWith("\"reads\":1024,\"p99Ms\":0.0}"), json);
        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
        String rolled = monitor.snapshot().toString();
        assertTrue(rolled.contains("\"read\":{\"count\":1,\"errors\":1"), rolled);
        assertTrue(rolled.endsWith("\"reads\":0,\"p99Ms\":null}"), rolled);
        clock.addAndGet(TimeUnit.DAYS.toNanos(1));
        String empty = monitor.snapshot().toString();
        assertTrue(empty.contains("\"read\":{\"count\":0,\"errors\":0"), empty);
    }
}
