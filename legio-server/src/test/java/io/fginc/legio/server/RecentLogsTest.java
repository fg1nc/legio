package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.LoggingEvent;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class RecentLogsTest {
    static void log(RecentLogs logs, Level level, String message) {
        log(logs, level, message, "io.fginc.legio.internal.partition.Service");
    }

    private static void log(RecentLogs logs, Level level, String message, String logger) {
        var event = new LoggingEvent();
        event.setLoggerName(logger);
        event.setLevel(level);
        event.setMessage(message);
        event.setTimeStamp(1234);
        logs.append(event);
    }

    @Test
    void warningsSurviveDebugAndFiltersApplyBeforeLimit() {
        var logs = new RecentLogs(20000);
        log(logs, Level.ERROR, "failure");
        log(logs, Level.WARN, "warning");
        for (int i = 0; i < 1000; i++) log(logs, Level.DEBUG, "noise " + i);
        String snapshot = logs.snapshot(0, Level.WARN, "partition");
        assertTrue(snapshot.contains("failure"));
        assertTrue(snapshot.contains("warning"));
        assertFalse(snapshot.contains("noise"));
        assertEquals(101, logs.snapshot(0, Level.TRACE, null).lines().count());
        assertEquals(1, logs.snapshot(0, Level.TRACE, "map").lines().count());
        assertEquals(1, logs.snapshot(1002, Level.TRACE, null).lines().count());
        assertTrue(logs.snapshot(1001, Level.DEBUG, null).contains("noise 999"));
    }

    @Test
    void truncationRespectsUtf8AndEscapesControlCharacters() {
        var logs = new RecentLogs(400);
        log(logs, Level.WARN, "\n\033" + "🚀".repeat(100));
        var lines = logs.snapshot(0, Level.TRACE, null).lines().toList();
        assertEquals(2, lines.size());
        String text = lines.getLast().substring("1234 ".length());
        assertTrue(text.getBytes(StandardCharsets.UTF_8).length <= 80);
        assertTrue(text.endsWith("~"));
        assertFalse(text.contains("�"));
        assertFalse(text.contains("\033"));
        log(logs, Level.ERROR, "replacement");
        assertEquals(2, logs.snapshot(0, Level.TRACE, null).lines().count());
    }

    @Test
    void disabledOrInvalid() {
        assertNull(RecentLogs.install("0"));
        assertThrows(IllegalArgumentException.class, () -> RecentLogs.install("-1"));
        assertThrows(IllegalArgumentException.class, () -> RecentLogs.install("bad"));
    }

    @Test
    void summarizesWarningsAndMasksCredentials() {
        var logs = new RecentLogs(20000);
        for (int i = 0; i < 4201; i++) log(logs, Level.WARN, "lost connection LEGIO_CLUSTER_SECRET=unsafe");
        log(logs, Level.ERROR, "https://user:unsafe@localhost/");
        String snapshot = logs.snapshot(0, Level.TRACE, null);
        assertFalse(snapshot.contains("unsafe"));
        assertTrue(snapshot.contains("repeated 4200 times"));
        assertEquals(4, snapshot.lines().count());
        assertEquals(snapshot, logs.snapshot(0, Level.TRACE, null));
    }

    @Test
    void separateRotationAndHistorySurviveRestart(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws Exception {
        var files = new LogFiles(dir, 100000);
        var logs = new RecentLogs(0, files);
        for (int i = 0; i < 20; i++) log(logs, Level.ERROR, i + "🚀".repeat(1450));
        log(logs, Level.INFO, "Legio server ready", LegioServer.class.getName());
        log(logs, Level.INFO, "Members (2): a b", "io.fginc.legio.internal.cluster.SwimMembership");
        log(logs, Level.INFO, "ordinary message");
        log(logs, Level.WARN, "alert token=unsafe");
        for (int i = 0; i < 80; i++) log(logs, Level.DEBUG, "noise".repeat(400));
        logs.stop();
        assertEquals(0, files.lost());
        for (String suffix : new String[] {"", ".1"}) {
            assertTrue(java.nio.file.Files.size(dir.resolve("legio-errors.log" + suffix)) <= 40000);
            assertTrue(java.nio.file.Files.size(dir.resolve("legio-recent.log" + suffix)) <= 10000);
        }
        try (var restarted = new LogFiles(dir, 100000)) {
            String all = restarted.history(1235, Level.INFO, null);
            assertTrue(all.contains("Legio server ready") && all.contains("Members (2)"));
            assertFalse(all.contains("ordinary message"));
            String page = restarted.history(1235, Level.WARN, "partition");
            assertTrue(page.contains("alert"));
            assertFalse(page.contains("noise") || page.contains("unsafe"));
            assertTrue(page.contains("19🚀"));
            assertFalse(restarted.history(1235, Level.ERROR, null).contains("alert"));
            assertEquals(1, restarted.history(1234, Level.TRACE, null).lines().count());
            assertEquals(1, restarted.history(1235, Level.TRACE, "map").lines().count());
        }
    }
}
