package io.fginc.legio.internal.store;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioAccess;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.node.Machine;
import io.fginc.legio.internal.node.Node;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.spi.MapJournal;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class RecoveryDiagnosticsTest {
    enum Outcome {
        MOVED,
        DELETED,
        BOTH_FAILED
    }

    @ParameterizedTest
    @EnumSource
    void reportsOnlyConfirmedFileOperations(Outcome outcome, @TempDir Path dir) throws IOException {
        Path maps = dir.resolve("maps");
        var disk = new FaultyDisk();
        var config = config(dir);
        try (var node = start(config, disk)) {
            var orders = node.<String, String>memberMap("orders");
            orders.put("a", "first");
            orders.put("a", "second");
        }

        Path log = maps.resolve("0").resolve("log-1");
        disk.disk.flipBit(log, disk.size(log) - 1);
        disk.failMove = path -> outcome != Outcome.MOVED && path.equals(log);
        disk.failDelete = path -> outcome == Outcome.BOTH_FAILED && path.equals(log);

        try (var warnings = new Warnings()) {
            if (outcome == Outcome.BOTH_FAILED) {
                // Snapshot cleanup retries the deletion. A persistent failure prevents startup.
                var error = assertThrows(LegioException.class, () -> start(config, disk));
                assertTrue(error.getMessage().contains("Cannot delete " + log), error::getMessage);
            } else {
                try (var node = start(config, disk)) {
                    assertEquals(
                            "first", node.<String, String>memberMap("orders").get("a"));
                }
                var member = warnings.messages(Node.class);
                assertTrue(member.stream().anyMatch(m -> m.contains("partition(s) [0]")), member::toString);
                assertFalse(member.stream().anyMatch(m -> m.contains("corrupt")), member::toString);
            }

            var journal = warnings.messages(MapJournal.class);
            assertFalse(journal.stream().anyMatch(m -> m.contains("records are set aside")), journal::toString);
            List<Path> kept = disk.list(maps.resolve("corrupt"));
            assertEquals(outcome == Outcome.BOTH_FAILED, disk.exists(log));
            assertEquals(outcome == Outcome.MOVED ? 1 : 0, kept.size());
            String expected = switch (outcome) {
                case MOVED -> "Moved " + log + " to " + kept.getFirst();
                case DELETED -> "Deleted " + log + " after failing to move it to " + maps.resolve("corrupt");
                case BOTH_FAILED -> "Could not move " + log + " to " + maps.resolve("corrupt") + " or delete it";
            };
            var fileOutcomes = journal.stream()
                    .filter(m -> m.contains(log.toString()) && !m.startsWith("Journal "))
                    .toList();
            assertEquals(List.of(expected), fileOutcomes);
        }
    }

    @Test
    void aDamagedSnapshotIsNotReportedAsMovedWhenRenameFails(@TempDir Path dir) throws IOException {
        var disk = new FaultyDisk();
        var snapshot = dir.resolve("maps").resolve("0").resolve("snapshot-1");
        disk.createDirectories(snapshot.getParent());
        disk.create(snapshot).close(); // empty file, no valid header
        disk.failMove = snapshot::equals;

        try (var warnings = new Warnings();
                var node = start(config(dir), disk)) {
            assertTrue(node.memberMap("orders").isEmpty());
            assertFalse(disk.exists(snapshot));
            var journal = warnings.messages(MapJournal.class);
            assertTrue(journal.stream().anyMatch(m -> m.startsWith("Deleted " + snapshot)), journal::toString);
            assertFalse(
                    journal.stream().anyMatch(m -> m.contains("set aside") || m.startsWith("Moved ")),
                    journal::toString);
        }
    }

    private static LegioConfig config(Path dir) {
        return LegioConfig.builder()
                .port(TestPorts.one())
                .multicast(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .joinWait(Duration.ofMillis(200))
                .partitionCount(1)
                .dataDir(dir)
                .persistentMaps("orders")
                .persistenceDir(dir.resolve("maps"))
                .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
                .build();
    }

    private static LegioNode start(LegioConfig config, FaultyDisk disk) {
        var machine = new Machine(new ThreadScheduler(), new SplittableRandom(42), disk);
        return LegioAccess.start(new Node(config, machine, null));
    }

    private static final class Warnings extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger("io.fginc.legio");
        private final List<LogRecord> records = new CopyOnWriteArrayList<>();

        Warnings() {
            logger.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getLevel() == Level.WARNING) records.add(record);
        }

        List<String> messages(Class<?> source) {
            return records.stream()
                    .filter(r -> source.getName().equals(r.getLoggerName()))
                    .map(LogRecord::getMessage)
                    .toList();
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }
}
