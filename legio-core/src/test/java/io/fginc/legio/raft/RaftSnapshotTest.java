package io.fginc.legio.raft;

import static io.fginc.legio.raft.RaftLogTest.A;
import static io.fginc.legio.raft.RaftLogTest.B;
import static io.fginc.legio.raft.RaftLogTest.C;
import static io.fginc.legio.raft.RaftLogTest.D;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.raft.RaftMessages.AppendRequest;
import io.fginc.legio.raft.RaftMessages.SnapshotRequest;
import io.fginc.legio.sim.SimDisk;
import io.fginc.legio.sim.Simulation;
import io.fginc.legio.spi.StateMachine;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Drive a follower and its disk directly, advancing the scheduler only when the encoder may run. */
class RaftSnapshotTest {

    private static final List<Peer> PEERS = List.of(A, B, C);
    private static final Path GROUP = Path.of("/raft/g");
    private final Simulation sim = Simulation.builder(1).build();
    private final SimDisk disk = new SimDisk();
    private final RaftService service = new RaftService(
            3,
            RaftSettings.of(2, Duration.ofSeconds(5)),
            A.member(),
            null,
            null,
            sim.scheduler().group("follower"),
            sim.scheduler().clock(),
            new Random(1),
            RaftStore.memory(A.id()));
    private final RaftNode node = new RaftNode("g", service, Counter::new, new DiskRaftStorage(disk, GROUP));

    private int captures;
    private int encodings;
    private boolean underLock;
    private Runnable duringEncoding = () -> {};

    private final class Counter implements StateMachine {
        private byte count;

        @Override
        public void check(byte[] command) {}

        @Override
        public byte[] apply(long index, long time, byte[] command) {
            return new byte[] {++count};
        }

        @Override
        public byte[] query(byte[] query) {
            return new byte[] {count};
        }

        @Override
        public Supplier<byte[]> captureSnapshot() {
            captures++;
            byte saved = count;
            return () -> {
                encodings++;
                underLock |= Thread.holdsLock(node);
                duringEncoding.run();
                return new byte[] {saved};
            };
        }

        @Override
        public void restore(byte[] data) {
            count = data[0];
        }
    }

    @AfterEach
    void close() {
        node.close();
        sim.close();
    }

    private void start() {
        node.boot("boot", PEERS);
        append(1, 0, 0, 2, LogEntry.config(1, 10, PEERS), command(1, 20));
    }

    private static LogEntry command(long term, long time) {
        return new LogEntry(term, time, LogEntry.COMMAND, new byte[0]);
    }

    private void append(long term, long prev, long prevTerm, long commit, LogEntry... entries) {
        assertTrue(node.onAppend(
                        new AppendRequest("g", "boot", A.id(), B, term, prev, prevTerm, List.of(entries), commit, 0))
                .success());
    }

    private void drain() {
        sim.runFor(Duration.ofMillis(1));
    }

    private RaftStorage.State restart() throws IOException {
        node.close();
        try (DiskRaftStorage storage = new DiskRaftStorage(disk, GROUP)) {
            return storage.load();
        }
    }

    @Test
    void aFullWindowOfAppliedBytesTriggersBeforeTheEntryLimitEvenWhileEncoding() {
        RaftNode follower = new RaftNode("g", service, Counter::new, RaftStorage.memory());
        follower.boot("boot", PEERS);
        LogEntry large = RaftLogTest.command(1, 16 * 1024 * 1024 - LogEntry.OVERHEAD);
        try {
            assertTrue(follower.onAppend(new AppendRequest("g", "boot", A.id(), B, 1, 0, 0, List.of(large), 0, 0))
                    .success());
            drain();
            assertEquals(0, captures, "uncommitted bytes do not count");
            assertTrue(follower.onAppend(new AppendRequest("g", "boot", A.id(), B, 1, 1, 1, List.of(), 1, 0))
                    .success());
            assertEquals(1, captures);
            assertTrue(follower.onAppend(new AppendRequest("g", "boot", A.id(), B, 1, 1, 1, List.of(large), 2, 0))
                    .success());
            assertEquals(1, captures);
            drain();
            assertEquals(2, encodings);
            assertEquals(2, follower.snapshotIndex());
            assertEquals(1, follower.logBase(), "only one of these entries fits in the catch-up log");

            assertTrue(
                    follower.onAppend(new AppendRequest("g", "boot", A.id(), B, 1, 2, 1, List.of(command(1, 1)), 3, 0))
                            .success());
            drain();
            assertEquals(2, captures, "published bytes do not count twice");
        } finally {
            follower.close();
        }
    }

    @Test
    void installationResetsTheByteCountAndUsesTheLargerSnapshotAsItsNextBudget() {
        RaftNode follower = new RaftNode("g", service, Counter::new, RaftStorage.memory());
        follower.boot("boot", PEERS);
        int window = 16 * 1024 * 1024;
        LogEntry large = RaftLogTest.command(1, window - LogEntry.OVERHEAD);
        try {
            assertTrue(follower.onAppend(new AppendRequest("g", "boot", A.id(), B, 1, 0, 0, List.of(large), 1, 0))
                    .success());
            assertEquals(1, captures);
            follower.onSnapshot(
                    new SnapshotRequest("g", "boot", A.id(), B, 1, 2, 1, 0, PEERS, 0, new byte[window + 1], true));
            assertTrue(follower.onAppend(new AppendRequest("g", "boot", A.id(), B, 1, 2, 1, List.of(large), 3, 0))
                    .success());
            drain();
            assertEquals(2, follower.snapshotIndex());
            assertEquals(1, captures, "the new snapshot is one byte larger than the applied entry");
        } finally {
            follower.close();
        }
    }

    @Test
    void encodingRunsOutsideTheMonitor() {
        start();
        drain();
        assertEquals(1, encodings);
        assertFalse(underLock);
        assertEquals(2, node.snapshotIndex());
    }

    @Test
    void aNewTermAndAReplacedSuffixKeepTheStateAndPeersAtTheCapturedIndex() throws IOException {
        start();
        assertEquals(0, node.snapshotIndex());
        append(1, 2, 1, 2, command(1, 30), command(1, 40));
        LogEntry next = command(2, 35);
        LogEntry config = LogEntry.config(2, 45, List.of(A, B, D));
        append(2, 2, 1, 3, next, config);
        assertEquals(3, node.lastApplied());
        drain();

        RaftStorage.State stored = restart();
        assertEquals(2, stored.term());
        assertEquals(2, stored.snapshot().index());
        assertEquals(1, stored.snapshot().term());
        assertEquals(20, stored.snapshot().time());
        assertEquals(PEERS, stored.snapshot().peers());
        assertArrayEquals(new byte[] {1}, stored.snapshot().data());
        assertEquals(List.of(next, config), stored.entries());
    }

    @Test
    void oneEncoderCatchesUpToTheLatestStateEvenWhenAppendsStop() throws IOException {
        start();
        append(1, 2, 1, 4, command(1, 30), command(1, 40));
        append(1, 4, 1, 6, command(1, 50), command(1, 60));
        assertEquals(1, captures);
        assertEquals(0, encodings);
        assertEquals(6, node.lastApplied());
        drain();

        assertEquals(2, captures);
        assertEquals(2, encodings);
        assertEquals(6, node.snapshotIndex());
        assertEquals(4, node.logBase());
        RaftStorage.State stored = restart();
        assertEquals(6, stored.snapshot().index());
        assertArrayEquals(new byte[] {5}, stored.snapshot().data());
        assertTrue(stored.entries().isEmpty());
    }

    @Test
    void anInstalledSnapshotSupersedesAnEncodingInProgress() throws IOException {
        start();
        duringEncoding = () -> {
            node.onSnapshot(new SnapshotRequest("g", "boot", A.id(), B, 2, 7, 2, 70, PEERS, 0, new byte[] {6}, true));
            append(2, 7, 2, 8, command(2, 80));
        };
        drain();

        assertEquals(7, node.snapshotIndex());
        assertEquals(8, node.lastApplied());
        RaftStorage.State stored = restart();
        assertEquals(7, stored.snapshot().index());
        assertArrayEquals(new byte[] {6}, stored.snapshot().data());
        assertEquals(List.of(command(2, 80)), stored.entries());
    }

    @Test
    void aFailedEncoderLeavesTheLogIntactAndRetriesOnNewProgress() {
        start();
        duringEncoding = () -> {
            throw new IllegalStateException("failed to encode");
        };
        drain();
        assertNull(node.failure());
        assertEquals(0, node.snapshotIndex());
        assertEquals(2, node.entries().size());
        assertEquals(1, encodings);

        duringEncoding = () -> {};
        append(1, 2, 1, 3, command(1, 30));
        drain();
        assertEquals(3, node.snapshotIndex());
        assertEquals(2, encodings);
    }

    @Test
    void aSnapshotWriteFailureStopsTheCopyAndTheDurableLogSurvives() throws IOException {
        start();
        disk.failNextForce();
        drain();
        assertTrue(node.failure().contains("write-back failed"));
        assertFalse(node.onAppend(new AppendRequest("g", "boot", A.id(), B, 1, 2, 1, List.of(command(1, 30)), 3, 0))
                .success());
        RaftStorage.State stored = restart();
        assertNull(stored.snapshot());
        assertEquals(2, stored.entries().size());
    }

    @Test
    void closingBeforeTheTaskRunsSkipsTheEncoding() {
        start();
        node.close();
        drain();
        assertEquals(0, encodings);
    }

    @Test
    void closingDuringEncodingDoesNotPublishOrWriteTheSnapshot() throws IOException {
        start();
        duringEncoding = node::close;
        drain();
        assertEquals(0, node.snapshotIndex());
        RaftStorage.State stored = restart();
        assertNull(stored.snapshot());
        assertEquals(2, stored.entries().size());
    }
}
