package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class ObservatoryTest {
    @Test
    void theSnapshotIncludesOnlyRecentCompletedReadsAndDoesNotConsumeThem() {
        var clock = new AtomicLong();
        var monitor = new Observatory(clock::get);
        check(monitor, 0, "null");
        for (int n = 100; n >= 1; n--) monitor.recordRead(TimeUnit.MILLISECONDS.toNanos(n));
        check(monitor, 100, "99.0");
        check(monitor, 100, "99.0");
        clock.set(TimeUnit.SECONDS.toNanos(29));
        monitor.recordRead(250_000);
        clock.set(TimeUnit.SECONDS.toNanos(30));
        check(monitor, 1, "0.25");
        for (int i = 0; i < 1024; i++) monitor.recordRead(0);
        check(monitor, 1024, "0.0");
    }

    @Test
    void unsupportedMeasurementsAreNotReportedAsZero() {
        String json = JvmReport.json(new io.fginc.legio.JvmInfo("node", 5, 6, "25", 7, -1, 12, 14, -1, 4, 0, 0))
                .toString();
        assertTrue(json.contains("\"cpuPercent\":null") && json.contains("\"directBytes\":null"), json);
        assertTrue(json.contains("\"collections\":0") && json.contains("\"collectionMs\":0"), json);
    }

    private static void check(Observatory monitor, int count, String expected) {
        String json = monitor.snapshot().toString();
        assertTrue(json.endsWith("\"reads\":" + count + ",\"p99Ms\":" + expected + "}"), json);
    }
}
