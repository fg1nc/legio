package io.fginc.legio.raft;

import static io.fginc.legio.raft.RaftLogTest.A;
import static io.fginc.legio.raft.RaftLogTest.B;
import static io.fginc.legio.raft.RaftLogTest.C;
import static io.fginc.legio.raft.RaftLogTest.D;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.store.FileDisk;
import io.fginc.legio.sim.SimDisk;
import io.fginc.legio.spi.StorageDisk;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.CRC32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RaftStorageTest {

    @TempDir
    Path dir;

    static LogEntry entry(long term, int value) {
        return new LogEntry(term, 1000 + value, LogEntry.COMMAND, new byte[] {(byte) value});
    }

    private RaftStorage.State reopen(Path group) throws IOException {
        return reopen(FileDisk.INSTANCE, group);
    }

    private static RaftStorage.State reopen(StorageDisk disk, Path group) throws IOException {
        try (DiskRaftStorage storage = new DiskRaftStorage(disk, group)) {
            return storage.load();
        }
    }

    @Test
    void anEmptyDirectoryHoldsTheEmptyState() throws IOException {
        RaftStorage.State state = reopen(dir.resolve("g"));
        assertEquals(0, state.term());
        assertNull(state.votedFor());
        assertNull(state.snapshot());
        assertEquals(List.of(), state.entries());
    }

    @Test
    void voteEntriesAndTruncationsSurviveARestart() throws IOException {
        Path group = dir.resolve("g");
        try (DiskRaftStorage storage = new DiskRaftStorage(FileDisk.INSTANCE, group)) {
            storage.load();
            storage.saveVote(3, "b");
            storage.append(1, List.of(entry(1, 1), entry(1, 2), entry(2, 3)));
            storage.truncate(3);
            storage.append(3, List.of(entry(3, 4), LogEntry.config(3, 0, List.of(A, B, D))));
        }

        RaftStorage.State state = reopen(group);
        assertEquals(3, state.term());
        assertEquals("b", state.votedFor());
        assertEquals(
                List.of(entry(1, 1), entry(1, 2), entry(3, 4), LogEntry.config(3, 0, List.of(A, B, D))),
                state.entries());
        assertEquals(List.of(A, B, D), state.entries().getLast().peers());
        // the log was rewritten at load: a second restart reads the same
        assertEquals(state.entries(), reopen(group).entries());
    }

    @Test
    void aSnapshotReplacesTheEntriesItCovers() throws IOException {
        Path group = dir.resolve("g");
        try (DiskRaftStorage storage = new DiskRaftStorage(FileDisk.INSTANCE, group)) {
            storage.load();
            storage.append(1, List.of(entry(1, 1), entry(1, 2), entry(1, 3), entry(1, 4)));
            storage.saveSnapshot(
                    new RaftStorage.Snapshot(2, 1, 1002, List.of(A, B, C), new byte[] {7, 8}),
                    List.of(entry(1, 3), entry(1, 4)));
            storage.append(5, List.of(entry(2, 5)));
        }

        RaftStorage.State state = reopen(group);
        assertEquals(2, state.snapshot().index());
        assertEquals(1, state.snapshot().term());
        assertEquals(1002, state.snapshot().time());
        assertEquals(List.of(A, B, C), state.snapshot().peers());
        assertArrayEquals(new byte[] {7, 8}, state.snapshot().data());
        assertEquals(List.of(entry(1, 3), entry(1, 4), entry(2, 5)), state.entries());
    }

    @Test
    void aStreamedSnapshotIsStillOneRecordWithItsOriginalLengthAndChecksum() throws IOException {
        Path group = dir.resolve("g");
        List<Peer> voters = List.of(A, B, C);
        for (int size : new int[] {0, 1024 * 1024, 2 * 1024 * 1024 + 19}) {
            byte[] data = new byte[size];
            new SplittableRandom(size).nextBytes(data);
            try (DiskRaftStorage storage = new DiskRaftStorage(FileDisk.INSTANCE, group)) {
                storage.load();
                storage.saveSnapshot(new RaftStorage.Snapshot(3, 2, 1003, voters, data), List.of(entry(2, 4)));
            }

            // Serialize the previous one-piece format independently of the storage writer.
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            out.writeLong(3);
            out.writeLong(2);
            out.writeLong(1003);
            Peer.writeAll(out, voters);
            out.writeInt(data.length);
            out.write(data);
            byte[] payload = bytes.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(payload);
            byte[] expected = ByteBuffer.allocate(8 + payload.length)
                    .putInt(payload.length)
                    .putInt((int) crc.getValue())
                    .put(payload)
                    .array();
            assertArrayEquals(expected, Files.readAllBytes(group.resolve("snapshot")));
            var stored = reopen(group);
            assertArrayEquals(data, stored.snapshot().data());
            assertEquals(List.of(entry(2, 4)), stored.entries());
        }
    }

    @Test
    void aTornRecordAtTheEndOfTheLogIsIgnored() throws IOException {
        Path group = dir.resolve("g");
        try (DiskRaftStorage storage = new DiskRaftStorage(FileDisk.INSTANCE, group)) {
            storage.load();
            storage.append(1, List.of(entry(1, 1), entry(1, 2)));
        }
        Files.write(group.resolve("log"), new byte[] {0, 0, 0, 40, 1, 2, 3}, StandardOpenOption.APPEND);

        assertEquals(List.of(entry(1, 1), entry(1, 2)), reopen(group).entries());
    }

    @Test
    void everyKindOfTornTailIsDropped() throws IOException {
        byte[][] tails = {
            {0, 0, 0, 40, 1, 2, 3}, // header and part of the payload
            {0, 0, 0}, // part of the header
            {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}, // zeros: the file grew, nothing landed
        };
        for (byte[] tail : tails) {
            Path group = dir.resolve("g" + tail.length);
            try (DiskRaftStorage storage = new DiskRaftStorage(FileDisk.INSTANCE, group)) {
                storage.load();
                storage.append(1, List.of(entry(1, 1), entry(1, 2)));
            }
            Files.write(group.resolve("log"), tail, StandardOpenOption.APPEND);
            assertEquals(List.of(entry(1, 1), entry(1, 2)), reopen(group).entries(), Arrays.toString(tail));
        }
    }

    @Test
    void aLastRecordWhoseCrcFailsIsATornAppend() throws IOException {
        SimDisk disk = new SimDisk();
        Path group = Path.of("/raft/g");
        try (DiskRaftStorage storage = new DiskRaftStorage(disk, group)) {
            storage.load();
            storage.append(1, List.of(entry(1, 1), entry(1, 2)));
        }
        disk.flipBit(group.resolve("log"), disk.size(group.resolve("log")) - 1);

        assertEquals(List.of(entry(1, 1)), reopen(disk, group).entries());
    }

    @Test
    void aDamagedRecordInsideTheLogStopsTheLoad() throws IOException {
        SimDisk disk = new SimDisk();
        Path group = Path.of("/raft/g");
        try (DiskRaftStorage storage = new DiskRaftStorage(disk, group)) {
            storage.load();
            storage.append(1, List.of(entry(1, 1), entry(1, 2), entry(1, 3)));
        }
        disk.flipBit(group.resolve("log"), 12);

        IOException e = assertThrows(IOException.class, () -> reopen(disk, group));
        assertTrue(e.getMessage().contains("CRC") && e.getMessage().contains("offset 0"), e.getMessage());
        // the damaged log is left as it is, for whoever repairs the disk
        assertThrows(IOException.class, () -> reopen(disk, group));
    }

    @Test
    void aGapInTheLogStopsTheLoad() throws IOException {
        Path group = dir.resolve("g");
        try (DiskRaftStorage storage = new DiskRaftStorage(FileDisk.INSTANCE, group)) {
            storage.load();
            storage.append(1, List.of(entry(1, 1)));
            storage.append(3, List.of(entry(1, 3)));
        }

        IOException e = assertThrows(IOException.class, () -> reopen(group));
        assertTrue(e.getMessage().contains("entry 3 follows 1"), e.getMessage());
    }

    @Test
    void aDamagedVoteOrSnapshotStopsTheLoad() throws IOException {
        for (String file : List.of("vote", "snapshot")) {
            SimDisk disk = new SimDisk();
            Path group = Path.of("/raft/g");
            try (DiskRaftStorage storage = new DiskRaftStorage(disk, group)) {
                storage.load();
                storage.saveVote(4, "b");
                storage.append(1, List.of(entry(1, 1), entry(2, 2), entry(4, 3)));
                storage.saveSnapshot(
                        new RaftStorage.Snapshot(2, 2, 1002, List.of(A, B, C), new byte[] {7}), List.of(entry(4, 3)));
            }
            disk.flipBit(group.resolve(file), disk.size(group.resolve(file)) - 1);

            IOException e = assertThrows(IOException.class, () -> reopen(disk, group), file);
            assertTrue(e.getMessage().contains(group.resolve(file).toString()), e.getMessage());
        }
    }

    @Test
    void anEmptyVoteFileStopsTheLoad() throws IOException {
        SimDisk disk = new SimDisk();
        Path group = Path.of("/raft/g");
        try (DiskRaftStorage storage = new DiskRaftStorage(disk, group)) {
            storage.load();
            storage.saveVote(4, "b");
        }
        disk.truncate(group.resolve("vote"), 0);

        assertThrows(IOException.class, () -> reopen(disk, group));
    }

    @Test
    void aLogOlderThanTheSnapshotIsDroppedAfterACrashInsideSaveSnapshot() throws IOException {
        Path group = dir.resolve("g");
        try (DiskRaftStorage storage = new DiskRaftStorage(FileDisk.INSTANCE, group)) {
            storage.load();
            // a follower of the term-1 leader holds 5 uncommitted entries of term 1
            storage.append(1, List.of(entry(1, 1), entry(1, 2), entry(1, 3), entry(1, 4), entry(1, 5)));
        }
        Path oldLog = dir.resolve("old-log");
        Files.copy(group.resolve("log"), oldLog);
        try (DiskRaftStorage storage = new DiskRaftStorage(FileDisk.INSTANCE, group)) {
            storage.load();
            // the term-2 leader installs its snapshot at index 3 (term 2): the entries conflict, none is kept
            storage.saveSnapshot(new RaftStorage.Snapshot(3, 2, 2000, List.of(A, B, C), new byte[] {9}), List.of());
        }
        // a crash after the snapshot was replaced and before the log was: the old log is still there
        Files.copy(oldLog, group.resolve("log"), StandardCopyOption.REPLACE_EXISTING);

        RaftStorage.State state = reopen(group);
        assertEquals(3, state.snapshot().index());
        assertEquals(List.of(), state.entries(), "no term-1 entry after a term-2 snapshot");
    }

    @Test
    void aCrashAtAnyPointOfSaveSnapshotLeavesTheOldStateOrTheNew() throws IOException {
        Path group = Path.of("/raft/g");
        List<LogEntry> old = List.of(entry(1, 1), entry(1, 2), entry(1, 3), entry(1, 4), entry(1, 5));
        RaftStorage.Snapshot snapshot = new RaftStorage.Snapshot(3, 2, 2000, List.of(A, B, C), new byte[] {9});
        for (int crashAt = 0; ; crashAt++) {
            for (boolean powerLoss : List.of(false, true)) {
                SimDisk disk = new SimDisk();
                try (DiskRaftStorage storage = new DiskRaftStorage(disk, group)) {
                    storage.load();
                    storage.append(1, old);
                    disk.failAfter(crashAt);
                    try {
                        storage.saveSnapshot(snapshot, List.of());
                    } catch (IOException crashed) {
                        // the process dies here
                    }
                }
                boolean completed = !disk.failed();
                if (powerLoss) {
                    disk.powerLoss(new SplittableRandom(crashAt));
                } else {
                    disk.failAfter(Long.MAX_VALUE / 2);
                }
                RaftStorage.State state = reopen(disk, group);
                String at = "crash at change " + crashAt + (powerLoss ? " with power loss" : "");
                if (state.snapshot() == null) {
                    assertEquals(old, state.entries(), at);
                } else {
                    assertEquals(3, state.snapshot().index(), at);
                    assertEquals(List.of(), state.entries(), at);
                }
                if (completed && powerLoss) {
                    return;
                }
            }
        }
    }

    @Test
    void theStoreKeepsItsRaftIdAndBootAcrossRestarts() throws IOException {
        AtomicInteger ids = new AtomicInteger();
        RaftStore first = RaftStore.open(FileDisk.INSTANCE, dir, () -> "id-" + ids.incrementAndGet());
        assertTrue(first.durable());
        assertEquals("id-1", first.raftId());
        assertNull(first.boot());
        first.saveBoot(new RaftStore.Boot("boot", List.of(A, B, C)));

        RaftStore second = RaftStore.open(FileDisk.INSTANCE, dir, () -> "id-" + ids.incrementAndGet());
        assertEquals("id-1", second.raftId());
        assertEquals(new RaftStore.Boot("boot", List.of(A, B, C)), second.boot());
        assertEquals(1, ids.get());
    }

    @Test
    void eachGroupHasItsOwnDirectory() throws IOException {
        RaftStore store = RaftStore.open(FileDisk.INSTANCE, dir, () -> "id");
        try (RaftStorage one = store.group("one");
                RaftStorage two = store.group("two")) {
            one.load();
            two.load();
            one.saveVote(5, "a");
        }
        try (RaftStorage one = store.group("one");
                RaftStorage two = store.group("two")) {
            assertEquals(5, one.load().term());
            assertEquals(0, two.load().term());
        }
    }

    @Test
    void aMemoryStoreKeepsNothing() throws IOException {
        RaftStore store = RaftStore.memory("id");
        assertFalse(store.durable());
        store.saveBoot(new RaftStore.Boot("boot", List.of(A, B, C)));
        try (RaftStorage group = store.group("g")) {
            group.saveVote(4, "c");
            assertEquals(0, group.load().term());
        }
    }
}
