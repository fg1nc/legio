package io.fginc.legio.internal.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.sim.SimDisk;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.MapJournal;
import io.fginc.legio.spi.MapJournal.Sync;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.PersistenceProvider;
import io.fginc.legio.spi.StorageDisk;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DurablePartitionStoreTest {

    private static final int PARTITIONS = 3;
    private static final Path DIR = Path.of("/data/maps");
    private static final String KEPT = "kept";
    private static final String VOLATILE = "volatile";

    /** A store on {@code disk} whose snapshots wait in {@code tasks}. */
    private static MapJournal open(StorageDisk disk, Path dir, Sync sync, long logBytes, Deque<Runnable> tasks)
            throws IOException {
        return PersistenceProvider.load()
                .openJournal(
                        new InMemoryPartitionStore(PARTITIONS),
                        disk,
                        new MapJournal.Settings(dir, sync, logBytes),
                        PARTITIONS,
                        map -> map.equals(KEPT),
                        tasks::add,
                        () -> 1_000L);
    }

    private static Versioned value(String text, long timestamp) {
        return new Versioned(text.getBytes(StandardCharsets.UTF_8), timestamp, "w", new Expiry(timestamp + 5, 0));
    }

    private static byte[] key(String k) {
        return k.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void entriesOfPersistentMapsComeBackExactly(@TempDir Path dir) throws IOException {
        Deque<Runnable> tasks = new ArrayDeque<>();
        try (MapJournal store = open(FileDisk.INSTANCE, dir, Sync.ALWAYS, 1 << 20, tasks)) {
            store.recover();
            store.put(0, KEPT, key("a"), value("1", 10));
            store.put(0, KEPT, key("b"), value("2", 11));
            store.put(0, KEPT, key("b"), new Versioned(null, 12, "w"));
            store.put(1, KEPT, key("c"), value("3", 13));
            store.put(1, KEPT, key("d"), value("4", 14));
            store.remove(1, KEPT, key("d"));
            store.put(2, VOLATILE, key("e"), value("5", 15));
            store.put(2, KEPT, key("f"), value("6", 16));
            store.removeMap(2, KEPT);
        }
        try (MapJournal store = open(FileDisk.INSTANCE, dir, Sync.ALWAYS, 1 << 20, tasks)) {
            MapJournal.Recovery recovery = store.recover();
            assertEquals(3, recovery.entries());
            assertEquals(13, recovery.maxTimestamp());
            assertArrayEquals(key("1"), store.get(0, KEPT, key("a")).value());
            assertEquals(new Expiry(15, 0), store.get(0, KEPT, key("a")).expiry());
            assertTrue(store.get(0, KEPT, key("b")).removed());
            assertEquals(12, store.get(0, KEPT, key("b")).timestamp());
            assertNull(store.get(1, KEPT, key("d")));
            assertNull(store.get(2, VOLATILE, key("e")), "not persistent");
            assertNull(store.get(2, KEPT, key("f")));
            assertEquals(List.of(), recovery.damaged());
        }
    }

    @Test
    void anEntryLeftOutStaysInMemoryOnly() throws IOException {
        SimDisk disk = new SimDisk();
        var kept = new MapJournal.Kept() {
            @Override
            public boolean map(String map) {
                return map.equals(KEPT);
            }

            @Override
            public boolean entry(String map, byte[] key) {
                return key[0] != '-';
            }
        };
        try (MapJournal store = open(disk, kept)) {
            store.recover();
            store.put(0, KEPT, key("-a"), value("1", 10));
            store.remove(0, KEPT, key("-a"));
            store.put(0, KEPT, key("-b"), value("2", 11));
            assertEquals(0, store.stats().records());
            assertArrayEquals(key("2"), store.get(0, KEPT, key("-b")).value());
            for (int i = 0; i < 200; i++) store.put(0, KEPT, key("c"), value("v" + i, 20 + i));
            assertTrue(store.stats().snapshots() > 0);
        }
        try (MapJournal store = open(disk, kept)) {
            assertEquals(1, store.recover().entries());
            assertNull(store.get(0, KEPT, key("-b")));
            assertArrayEquals(key("v199"), store.get(0, KEPT, key("c")).value());
        }
    }

    private static MapJournal open(SimDisk disk, MapJournal.Kept kept) throws IOException {
        return PersistenceProvider.load()
                .openJournal(
                        new InMemoryPartitionStore(PARTITIONS),
                        disk,
                        new MapJournal.Settings(DIR, Sync.ALWAYS, 2_000),
                        PARTITIONS,
                        kept,
                        Runnable::run,
                        () -> 1_000L);
    }

    @Test
    void snapshotsReplaceTheJournals(@TempDir Path dir) throws IOException {
        Deque<Runnable> tasks = new ArrayDeque<>();
        try (MapJournal store = open(FileDisk.INSTANCE, dir, Sync.INTERVAL, 2_000, tasks)) {
            store.recover();
            for (int i = 0; i < 500; i++) {
                store.put(0, KEPT, key("k" + (i % 20)), value("v" + i, i + 1));
                while (!tasks.isEmpty()) tasks.poll().run();
            }
            assertTrue(store.stats().snapshots() > 0);
            List<String> files = new ArrayList<>();
            try (var list = Files.list(dir.resolve("0"))) {
                list.forEach(f -> files.add(f.getFileName().toString()));
            }
            assertEquals(
                    1, files.stream().filter(f -> f.startsWith("snapshot-")).count(), files.toString());
            assertTrue(store.stats().logBytes() < 4_000, "journals folded: " + store.stats());
        }
        try (MapJournal store = open(FileDisk.INSTANCE, dir, Sync.INTERVAL, 2_000, tasks)) {
            assertEquals(20, store.recover().entries());
            assertArrayEquals(key("v499"), store.get(0, KEPT, key("k19")).value());
        }
    }

    @Test
    void droppedPartitionLeavesNothing() throws IOException {
        SimDisk disk = new SimDisk();
        Deque<Runnable> tasks = new ArrayDeque<>();
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, tasks)) {
            store.recover();
            store.put(1, KEPT, key("a"), value("1", 1));
            store.clear(1);
            assertFalse(disk.exists(DIR.resolve("1")));
            store.put(1, KEPT, key("b"), value("2", 2));
        }
        disk.powerLoss(new SplittableRandom(1));
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, tasks)) {
            store.recover();
            assertNull(store.get(1, KEPT, key("a")));
            assertArrayEquals(key("2"), store.get(1, KEPT, key("b")).value());
        }
    }

    /** Whatever the operation at which the disk fails and the power goes, each entry is in one place or the other. */
    @Test
    void entriesSetAsideSurviveACrashAtAnyPoint() throws IOException {
        for (Sync sync : Sync.values()) {
            for (long seed = 1; seed <= 10; seed++) {
                boolean failed = true;
                for (int crash = 0; failed; crash++) {
                    SimDisk disk = new SimDisk();
                    try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>())) {
                        store.recover();
                        store.markAlive(77);
                        for (int p = 0; p < PARTITIONS; p++) {
                            store.put(p, KEPT, key("k"), value("v" + p, 10 + p));
                        }
                    }
                    MapJournal store = open(disk, DIR, sync, 1 << 20, new ArrayDeque<>());
                    store.recover();
                    disk.failAfter(crash);
                    Path aside = null;
                    try {
                        aside = store.setAside();
                        for (int p = 0; p < PARTITIONS; p++) {
                            assertTrue(store.isEmpty(p));
                        }
                    } catch (UncheckedIOException expected) {
                        // the disk failed
                    }
                    failed = aside == null;
                    store.close();
                    disk.powerLoss(new SplittableRandom(seed));

                    List<String> found = new ArrayList<>(values(disk, DIR));
                    for (Path dir : disk.list(DIR.resolve("set-aside"))) {
                        List<String> kept = values(disk, dir);
                        assertTrue(aside == null || dir.equals(aside));
                        assertTrue(aside == null || kept.size() == PARTITIONS);
                        found.addAll(kept);
                    }
                    found.sort(null);
                    assertEquals(List.of("v0", "v1", "v2"), found, sync + ", seed " + seed + ", crash " + crash);
                }
            }
        }
    }

    private static List<String> values(SimDisk disk, Path dir) throws IOException {
        List<String> found = new ArrayList<>();
        try (MapJournal store = open(disk, dir, Sync.ALWAYS, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            for (int p = 0; p < PARTITIONS; p++) {
                store.forEach(p, e -> found.add(new String(e.value().value(), StandardCharsets.UTF_8)));
            }
            if (!found.isEmpty()) {
                assertEquals(77, store.lastAlive());
            }
        }
        return found;
    }

    @Test
    void entriesSetAsideTwiceInTheSameSecondAreKeptApart() throws IOException {
        SimDisk disk = new SimDisk();
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            store.markAlive(77);
            store.put(0, KEPT, key("a"), value("1", 1));
            Path first = store.setAside();
            store.put(0, KEPT, key("a"), value("2", 2));
            Path second = store.setAside();
            store.put(0, KEPT, key("a"), value("3", 3));
            assertEquals(List.of("1"), values(disk, first));
            assertEquals(List.of("2"), values(disk, second));
        }
        assertEquals(List.of("3"), values(disk, DIR));
    }

    @Test
    void aDamagedRecordStopsTheReplayOfItsPartitionOnly() throws IOException {
        SimDisk disk = new SimDisk();
        Deque<Runnable> tasks = new ArrayDeque<>();
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, tasks)) {
            store.recover();
            store.put(0, KEPT, key("a"), value("1", 1));
            store.put(0, KEPT, key("b"), value("2", 2));
            store.put(0, KEPT, key("c"), value("3", 3));
            store.put(1, KEPT, key("d"), value("4", 4));
        }
        Path log = DIR.resolve("0").resolve("log-1");
        long secondRecord = disk.size(log) * 2 / 3;
        disk.flipBit(log, secondRecord);
        MapJournal.Recovery recovery;
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, tasks)) {
            recovery = store.recover();
            assertEquals(List.of(0), recovery.damaged());
            assertArrayEquals(key("1"), store.get(0, KEPT, key("a")).value());
            assertNull(store.get(0, KEPT, key("c")), "nothing after the damage");
            assertArrayEquals(key("4"), store.get(1, KEPT, key("d")).value());
            assertFalse(
                    disk.list(DIR.resolve("corrupt")).isEmpty(), disk.list(DIR) + " " + disk.list(DIR.resolve("0")));
            store.put(0, KEPT, key("e"), value("5", 5));
        }
        // the damage does not hide later writes at the next start
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, tasks)) {
            recovery = store.recover();
            assertEquals(List.of(), recovery.damaged());
            assertArrayEquals(key("1"), store.get(0, KEPT, key("a")).value());
            assertArrayEquals(key("5"), store.get(0, KEPT, key("e")).value());
        }
    }

    @Test
    void aDamagedSnapshotWhoseJournalsAreGoneDropsThePartition() throws IOException {
        SimDisk disk = new SimDisk();
        Deque<Runnable> tasks = new ArrayDeque<>();
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 200, tasks)) {
            store.recover();
            for (int i = 0; i < 20; i++) {
                store.put(0, KEPT, key("k" + i), value("v" + i, i + 1));
                while (!tasks.isEmpty()) tasks.poll().run();
            }
        }
        Path snapshot = disk.list(DIR.resolve("0")).stream()
                .filter(p -> p.getFileName().toString().startsWith("snapshot-"))
                .findFirst()
                .orElseThrow();
        disk.flipBit(snapshot, 40);
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 200, tasks)) {
            MapJournal.Recovery recovery = store.recover();
            assertEquals(List.of(0), recovery.damaged());
            assertTrue(store.isEmpty(0), "never a partial or stale copy");
        }
    }

    @Test
    void aSecondStoreCannotOpenTheSameDirectory() throws IOException {
        SimDisk disk = new SimDisk();
        MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>());
        assertThrows(IOException.class, () -> open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>()));
        store.close();
        open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>()).close();
    }

    @Test
    void aFailedWriteChangesNothingAndLaterWritesStillCount() throws IOException {
        SimDisk disk = new SimDisk();
        Deque<Runnable> tasks = new ArrayDeque<>();
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, tasks)) {
            store.recover();
            store.put(0, KEPT, key("a"), value("1", 1));
            disk.failAfter(0);
            assertThrows(UncheckedIOException.class, () -> store.put(0, KEPT, key("a"), value("2", 2)));
            assertArrayEquals(key("1"), store.get(0, KEPT, key("a")).value(), "not applied");
        }
    }

    @Test
    void aSnapshotThatCannotBeWrittenIsRetriedLaterNotAtEveryWrite() throws IOException {
        FaultyDisk disk = new FaultyDisk();
        java.util.concurrent.atomic.AtomicLong now = new java.util.concurrent.atomic.AtomicLong(1_000);
        try (MapJournal store = PersistenceProvider.load()
                .openJournal(
                        new InMemoryPartitionStore(PARTITIONS),
                        disk,
                        new MapJournal.Settings(DIR, Sync.NONE, 2_000),
                        PARTITIONS,
                        map -> map.equals(KEPT),
                        Runnable::run,
                        now::get)) {
            store.recover();
            long ts = 1;
            for (int i = 0; i < 200; i++) {
                store.put(0, KEPT, key("k" + i), value("v" + i, ts++));
            }
            long healthySnapshots = store.stats().snapshots();
            assertTrue(healthySnapshots > 0);
            disk.failCreate = path -> path.getFileName().toString().startsWith("snapshot-");
            int journals = disk.created("log-");
            int writes = 1_000;
            for (int i = 0; i < writes; i++) {
                store.put(0, KEPT, key("k" + (i % 200)), value("w" + i, ts++));
            }
            assertEquals(1, disk.refused.get(), "one snapshot attempt, then the wait, in " + writes + " writes");
            assertEquals(1, disk.created("log-") - journals, "journals opened by " + writes + " writes");

            now.addAndGet(1_000); // the first wait
            store.put(0, KEPT, key("k0"), value("again", ts++));
            assertEquals(2, disk.refused.get(), "a second attempt once the wait is over");
            store.put(0, KEPT, key("k1"), value("again", ts++));
            store.put(0, KEPT, key("k2"), value("again", ts++));
            assertEquals(2, disk.refused.get(), "then a longer wait");

            disk.failCreate = path -> false;
            now.addAndGet(60_000); // the longest wait
            store.put(0, KEPT, key("k0"), value("healed", ts++));
            assertEquals(healthySnapshots + 1, store.stats().snapshots());
            List<String> files = disk.list(DIR.resolve("0")).stream()
                    .map(p -> p.getFileName().toString())
                    .toList();
            assertEquals(
                    List.of("snapshot-"),
                    files.stream()
                            .map(f -> f.substring(0, f.indexOf('-') + 1))
                            .distinct()
                            .toList(),
                    files.toString());
        }
    }

    @Test
    void aClearWhoseRenameFailsKeepsTheFilesAndTheirState() throws IOException {
        FaultyDisk disk = new FaultyDisk();
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            store.put(0, KEPT, key("a"), value("1", 1));
            store.put(0, KEPT, key("b"), value("2", 2));
            disk.failMove = path -> path.equals(DIR.resolve("0"));
            assertThrows(UncheckedIOException.class, () -> store.clear(0));
            disk.failMove = path -> false;
            store.put(0, KEPT, key("c"), value("3", 3));
            assertEquals(3, store.liveCount(0, KEPT), "the clear failed: nothing was dropped");
        }
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            assertEquals(3, store.liveCount(0, KEPT), "the files hold what the store held");
            assertArrayEquals(key("3"), store.get(0, KEPT, key("c")).value());
        }
    }

    // --- failed syncs ---------------------------------------------------------------------------

    @Test
    void aWriteRefusedByAFailedSyncDoesNotComeBackAtTheNextStart() throws IOException {
        SimDisk disk = new SimDisk();
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            store.put(0, KEPT, key("a"), value("1", 1));
            disk.failNextForce();
            assertThrows(UncheckedIOException.class, () -> store.put(0, KEPT, key("b"), value("2", 2)));
            assertNull(store.get(0, KEPT, key("b")), "refused: not applied");
            assertTrue(store.failure() != null);
            assertThrows(
                    UncheckedIOException.class,
                    () -> store.put(1, KEPT, key("c"), value("3", 3)),
                    "the journals are no longer trusted");
            assertThrows(UncheckedIOException.class, () -> store.remove(0, KEPT, key("a")));
            assertArrayEquals(key("1"), store.get(0, KEPT, key("a")).value(), "reads go on");
            store.put(1, VOLATILE, key("d"), value("4", 4)); // not persistent: unaffected
        }
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            assertArrayEquals(key("1"), store.get(0, KEPT, key("a")).value());
            assertNull(store.get(0, KEPT, key("b")), "refused before the restart: not replayed");
            assertNull(store.failure());
            store.put(0, KEPT, key("e"), value("5", 5));
        }
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            assertArrayEquals(key("5"), store.get(0, KEPT, key("e")).value());
            assertNull(store.get(0, KEPT, key("b")));
        }
    }

    @Test
    void aFailedPeriodicSyncRefusesLaterWrites() throws IOException {
        SimDisk disk = new SimDisk();
        try (MapJournal store = open(disk, DIR, Sync.INTERVAL, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            store.put(0, KEPT, key("a"), value("1", 1));
            disk.failNextForce();
            assertFalse(store.syncDirty());
            assertThrows(UncheckedIOException.class, () -> store.put(0, KEPT, key("b"), value("2", 2)));
            assertFalse(store.syncDirty(), "a later sync that would succeed proves nothing");
        }
    }

    // --- snapshots ------------------------------------------------------------------------------

    @Test
    void withoutSyncASnapshotIsStillOnTheDiskBeforeItsJournalsGo() throws IOException {
        for (long seed = 1; seed <= 20; seed++) {
            SimDisk disk = new SimDisk();
            Deque<Runnable> tasks = new ArrayDeque<>();
            Map<String, String> atSnapshot = Map.of();
            try (MapJournal store = open(disk, DIR, Sync.NONE, 300, tasks)) {
                store.recover();
                for (int i = 0; i < 40; i++) {
                    store.put(0, KEPT, key("k" + i), value("v" + i, i + 1));
                    long before = store.stats().snapshots();
                    while (!tasks.isEmpty()) tasks.poll().run();
                    if (store.stats().snapshots() > before) {
                        atSnapshot = state(store);
                    }
                }
                assertTrue(store.stats().snapshots() > 0);
            }
            disk.powerLoss(new SplittableRandom(seed));
            try (MapJournal store = open(disk, DIR, Sync.NONE, 300, new ArrayDeque<>())) {
                store.recover();
                Map<String, String> recovered = state(store);
                for (Map.Entry<String, String> e : atSnapshot.entrySet()) {
                    assertEquals(e.getValue(), recovered.get(e.getKey()), "seed " + seed + ", " + e.getKey());
                }
            }
        }
    }

    @Test
    void fewSnapshotsAreWrittenAtOnce() throws IOException {
        SimDisk disk = new SimDisk();
        Deque<Runnable> tasks = new ArrayDeque<>();
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 200, tasks)) {
            store.recover();
            for (int i = 0; i < 10; i++) {
                for (int p = 0; p < PARTITIONS; p++) {
                    store.put(p, KEPT, key("k" + i), value("v" + i, i + 1));
                }
            }
            assertEquals(2, tasks.size(), "the others wait for a free slot");
            while (!tasks.isEmpty()) tasks.poll().run();
            store.put(PARTITIONS - 1, KEPT, key("last"), value("x", 100));
            assertEquals(1, tasks.size(), "the partition left waiting starts its snapshot at its next change");
            tasks.poll().run();
            assertEquals(PARTITIONS, store.stats().snapshots());
        }
    }

    // --- writes during a sync -------------------------------------------------------------------

    /** A disk whose syncs wait for {@link #release}, and that notes appends made during one. */
    private static final class SlowSyncDisk implements StorageDisk {
        private final SimDisk disk = new SimDisk();
        private final java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        private final java.util.concurrent.CountDownLatch syncing = new java.util.concurrent.CountDownLatch(1);
        volatile boolean tearNextAppend;
        volatile boolean slow;
        volatile boolean inSync;
        final List<String> appendsDuringSync = java.util.Collections.synchronizedList(new ArrayList<>());

        private AppendFile wrap(AppendFile file, Path path) {
            return new AppendFile() {
                @Override
                public void append(java.nio.ByteBuffer... buffers) throws IOException {
                    if (inSync) appendsDuringSync.add(path.toString());
                    if (tearNextAppend) {
                        tearNextAppend = false;
                        file.append(buffers[0].slice(0, 3));
                        throw new IOException("torn append");
                    }
                    file.append(buffers);
                }

                @Override
                public void force() throws IOException {
                    if (slow && path.getFileName().toString().startsWith("log-")) {
                        inSync = true;
                        syncing.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException e) {
                            throw new IOException(e);
                        }
                        inSync = false;
                    }
                    file.force();
                }

                @Override
                public long size() {
                    return file.size();
                }

                @Override
                public void close() throws IOException {
                    file.close();
                }
            };
        }

        @Override
        public void createDirectories(Path dir) throws IOException {
            disk.createDirectories(dir);
        }

        @Override
        public List<Path> list(Path dir) throws IOException {
            return disk.list(dir);
        }

        @Override
        public boolean exists(Path path) {
            return disk.exists(path);
        }

        @Override
        public boolean isDirectory(Path path) {
            return disk.isDirectory(path);
        }

        @Override
        public AppendFile create(Path file) throws IOException {
            return wrap(disk.create(file), file);
        }

        @Override
        public AppendFile append(Path file) throws IOException {
            return wrap(disk.append(file), file);
        }

        @Override
        public java.io.InputStream read(Path file) throws IOException {
            return disk.read(file);
        }

        @Override
        public long size(Path file) throws IOException {
            return disk.size(file);
        }

        @Override
        public void move(Path source, Path target) throws IOException {
            disk.move(source, target);
        }

        @Override
        public void delete(Path path) throws IOException {
            disk.delete(path);
        }

        @Override
        public void syncDirectory(Path dir) throws IOException {
            disk.syncDirectory(dir);
        }

        @Override
        public AutoCloseable lock(Path file) throws IOException {
            return disk.lock(file);
        }
    }

    @Test
    void aFailedAppendKeepsTheEarlierWritesForTheNextPeriodicSync() throws IOException {
        SlowSyncDisk disk = new SlowSyncDisk();
        try (MapJournal store = open(disk, DIR, Sync.INTERVAL, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            store.put(0, KEPT, key("a"), value("1", 1));
            assertTrue(store.syncDirty());
            store.put(0, KEPT, key("b"), value("2", 2));
            disk.tearNextAppend = true;
            assertThrows(UncheckedIOException.class, () -> store.put(0, KEPT, key("c"), value("3", 3)));
            assertNull(store.get(0, KEPT, key("c")));
            store.put(0, KEPT, key("d"), value("4", 4));
            assertTrue(store.syncDirty());
            assertNull(store.failure());
        }
        disk.disk.powerLoss(() -> 0L); // discard every unsynced byte
        try (MapJournal store = open(disk, DIR, Sync.INTERVAL, 1 << 20, new ArrayDeque<>())) {
            assertEquals(List.of(), store.recover().damaged());
            assertArrayEquals(key("1"), store.get(0, KEPT, key("a")).value());
            assertNull(store.get(0, KEPT, key("c")));
            assertArrayEquals(key("4"), store.get(0, KEPT, key("d")).value());
            assertTrue(store.get(0, KEPT, key("b")) != null, "lost an acknowledged write after syncDirty succeeded");
            assertArrayEquals(key("2"), store.get(0, KEPT, key("b")).value());
        }
    }

    @Test
    void aFailedSyncAfterATornAppendRefusesLaterWrites() throws IOException {
        SlowSyncDisk disk = new SlowSyncDisk();
        try (MapJournal store = open(disk, DIR, Sync.INTERVAL, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            store.put(0, KEPT, key("a"), value("1", 1));
            disk.tearNextAppend = true;
            disk.disk.failNextForce();
            UncheckedIOException error =
                    assertThrows(UncheckedIOException.class, () -> store.put(0, KEPT, key("b"), value("2", 2)));
            assertEquals("torn append", error.getCause().getMessage());
            assertEquals(1, error.getCause().getSuppressed().length);
            assertTrue(store.failure().contains("write-back failed"));
            assertFalse(store.syncDirty());
            assertThrows(UncheckedIOException.class, () -> store.put(1, KEPT, key("c"), value("3", 3)));
        }
    }

    /** The append that fails closes the journal: the end of the batch must still cover the writes before it. */
    @Test
    void aFailedAppendInABatchKeepsTheEarlierWritesOfTheBatch() throws IOException {
        SlowSyncDisk disk = new SlowSyncDisk();
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            store.inBatch(0, () -> {
                store.put(0, KEPT, key("a"), value("1", 1));
                disk.tearNextAppend = true;
                assertThrows(UncheckedIOException.class, () -> store.put(0, KEPT, key("b"), value("2", 2)));
                store.put(0, KEPT, key("c"), value("3", 3));
            });
            assertNull(store.failure());
        }
        disk.disk.powerLoss(() -> 0L); // discard every unsynced byte
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>())) {
            assertEquals(List.of(), store.recover().damaged());
            assertTrue(store.get(0, KEPT, key("a")) != null, "lost a write of a batch that ended");
            assertNull(store.get(0, KEPT, key("b")));
            assertArrayEquals(key("3"), store.get(0, KEPT, key("c")).value());
        }
    }

    @Test
    void aSyncThatFailsInsideABatchFailsTheBatch() throws IOException {
        SlowSyncDisk disk = new SlowSyncDisk();
        try (MapJournal store = open(disk, DIR, Sync.ALWAYS, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            store.put(0, KEPT, key("z"), value("0", 1)); // opens the journal
            assertThrows(
                    UncheckedIOException.class,
                    () -> store.inBatch(0, () -> {
                        store.put(0, KEPT, key("a"), value("1", 2));
                        disk.tearNextAppend = true;
                        disk.disk.failNextForce();
                        assertThrows(UncheckedIOException.class, () -> store.put(0, KEPT, key("b"), value("2", 3)));
                    }));
            assertTrue(store.failure() != null);
        }
    }

    @Test
    void rotatingAJournalCannotForgetHeldWritesAfterAFailedAppend() throws Exception {
        SlowSyncDisk disk = new SlowSyncDisk();
        try (MapJournal store = open(disk, DIR, Sync.INTERVAL, 200, new ArrayDeque<>())) {
            store.recover();
            store.put(0, KEPT, key("a"), value("1", 1));
            disk.slow = true;
            Thread sync = Thread.ofPlatform().start(store::syncDirty);
            try {
                assertTrue(disk.syncing.await(5, java.util.concurrent.TimeUnit.SECONDS));
                store.put(0, KEPT, key("b"), value("2", 2)); // held while a is being synced
                disk.tearNextAppend = true;
                // Crossing the snapshot threshold drains the held writes before closing the journal.
                assertThrows(UncheckedIOException.class, () -> store.put(0, KEPT, key("c"), value("3".repeat(200), 3)));
            } finally {
                disk.release.countDown();
                sync.join();
            }
            assertTrue(store.failure().contains("torn append"));
            assertFalse(store.syncDirty());
            assertThrows(UncheckedIOException.class, () -> store.put(1, KEPT, key("d"), value("4", 4)));
        }
    }

    @Test
    void writesMadeDuringAPeriodicSyncWaitForItAndAreWrittenRightAfter() throws Exception {
        SlowSyncDisk disk = new SlowSyncDisk();
        try (MapJournal store = open(disk, DIR, Sync.INTERVAL, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            store.put(0, KEPT, key("a"), value("1", 1));
            disk.slow = true;
            Thread sync = Thread.ofPlatform().start(store::syncDirty);
            disk.syncing.await();
            store.put(0, KEPT, key("b"), value("2", 2)); // would stall behind the sync if written now
            store.put(0, KEPT, key("c"), value("3", 3));
            assertArrayEquals(key("2"), store.get(0, KEPT, key("b")).value());
            assertEquals(List.of(), disk.appendsDuringSync, "nothing written to the journal during its sync");
            disk.release.countDown();
            sync.join();
            disk.slow = false;
        }
        try (MapJournal store = open(disk, DIR, Sync.INTERVAL, 1 << 20, new ArrayDeque<>())) {
            store.recover();
            assertArrayEquals(key("2"), store.get(0, KEPT, key("b")).value(), "written once the sync ended");
            assertArrayEquals(key("3"), store.get(0, KEPT, key("c")).value());
        }
    }

    // --- crash at every disk operation ----------------------------------------------------------

    /** Entries of the persistent map, by partition and key, described as text. */
    private static Map<String, String> state(PartitionStore store) {
        Map<String, String> state = new TreeMap<>();
        for (int p = 0; p < PARTITIONS; p++) {
            int partition = p;
            store.forEach(
                    p, KEPT, e -> state.put(partition + "/" + HexFormat.of().formatHex(e.key()), describe(e.value())));
        }
        return state;
    }

    private static String describe(Versioned v) {
        return (v.removed() ? "removed" : new String(v.value(), StandardCharsets.UTF_8)) + "@" + v.timestamp() + "/"
                + v.writer() + "/" + v.expiry();
    }

    /** What a workload did: the states after each step, how many steps were acknowledged and attempted. */
    private static final class Run {
        final List<Map<String, String>> states = new ArrayList<>();
        int acknowledged;
        int attempted;
        /** The last step before a successful {@link MapJournal#syncDirty}. */
        int synced;
        /** By partition, the last step of a group whose sync ended. */
        final int[] confirmed = new int[PARTITIONS];

        private final List<Group> waiting = new ArrayList<>();

        private record Group(int partition, int step, CompletableFuture<Void> sync) {}

        /** Notes the groups confirmed since the last call. */
        void confirm() {
            waiting.removeIf(g -> {
                if (!g.sync().isDone()) return false;
                if (!g.sync().isCompletedExceptionally())
                    confirmed[g.partition()] = Math.max(confirmed[g.partition()], g.step());
                return true;
            });
        }
    }

    /** How a workload makes its changes, and when it takes them as confirmed. */
    private enum Writes {
        /** Each on its own: confirmed when the call returns. */
        ALONE,
        /** In groups: confirmed when their shared sync ends. */
        GROUPED,
        /** In groups, wrongly confirmed when the call returns. */
        GROUPED_UNCONFIRMED
    }

    /** A change made to the store and, first, to a model that never fails. */
    private interface Step {
        void apply(PartitionStore store);
    }

    /**
     * Runs a random workload on {@code store} until the disk fails. A step is acknowledged once
     * the call (or its batch) returned; the state after each step comes from the model. Snapshots
     * run at random points.
     */
    private static Run workload(MapJournal store, Deque<Runnable> tasks, long seed, Writes writes) {
        SplittableRandom random = new SplittableRandom(seed);
        InMemoryPartitionStore model = new InMemoryPartitionStore(PARTITIONS);
        Run run = new Run();
        run.states.add(state(model));
        long[] clock = {100};
        try {
            for (int step = 0; step < 60; step++) {
                if (random.nextInt(8) == 0) {
                    int before = run.states.size() - 1;
                    if (store.syncDirty()) {
                        run.synced = before;
                    }
                }
                int p = random.nextInt(PARTITIONS);
                int roll = random.nextInt(100);
                if (roll < 15) {
                    int size = 2 + random.nextInt(4);
                    write(store, p, run, writes, () -> {
                        for (int i = 0; i < size; i++) {
                            byte[] k = key("k" + random.nextInt(12));
                            Versioned v = value("b" + clock[0], clock[0]++);
                            model.put(p, KEPT, k, v);
                            run.states.add(state(model));
                            run.attempted = run.states.size() - 1;
                            store.put(p, KEPT, k, v);
                        }
                    });
                    run.acknowledged = run.states.size() - 1;
                } else {
                    Step change;
                    if (roll < 60) {
                        byte[] k = key("k" + random.nextInt(12));
                        Versioned v = random.nextInt(10) == 0
                                ? new Versioned(null, clock[0]++, "w")
                                : value("v" + clock[0], clock[0]++);
                        change = s -> s.put(p, KEPT, k, v);
                    } else if (roll < 70) {
                        byte[] k = key("k" + random.nextInt(12));
                        Versioned v = value("x", clock[0]++);
                        change = s -> s.put(p, VOLATILE, k, v);
                    } else if (roll < 85) {
                        byte[] k = key("k" + random.nextInt(12));
                        change = s -> s.remove(p, KEPT, k);
                    } else if (roll < 92) {
                        // Not atomic: each removal may be on disk without the next ones, in the store's order.
                        Predicate<StoredEntry> even = e -> e.key()[e.key().length - 1] % 2 == 0;
                        List<StoredEntry> doomed = new ArrayList<>();
                        model.forEach(p, e -> {
                            if (even.test(e)) doomed.add(e);
                        });
                        for (StoredEntry e : doomed) {
                            model.remove(p, e.map(), e.key());
                            run.states.add(state(model));
                        }
                        run.attempted = run.states.size() - 1;
                        store.removeIf(p, even);
                        run.acknowledged = run.states.size() - 1;
                        change = null;
                    } else if (roll < 96) {
                        change = s -> s.removeMap(p, KEPT);
                    } else {
                        change = s -> s.clear(p);
                    }
                    if (change == null) {
                        while (!tasks.isEmpty() && random.nextInt(3) > 0) {
                            tasks.poll().run();
                        }
                        continue;
                    }
                    change.apply(model);
                    run.states.add(state(model));
                    run.attempted = run.states.size() - 1;
                    if (roll < 85 && writes != Writes.ALONE) write(store, p, run, writes, () -> change.apply(store));
                    else change.apply(store);
                    run.acknowledged = run.states.size() - 1;
                }
                while (!tasks.isEmpty() && random.nextInt(3) > 0) {
                    tasks.poll().run();
                }
                run.confirm();
            }
        } catch (UncheckedIOException crashed) {
            // the disk is gone: the process stops here
        }
        run.confirm();
        return run;
    }

    private static void write(MapJournal store, int p, Run run, Writes writes, Runnable changes) {
        if (writes == Writes.ALONE) {
            store.inBatch(p, changes);
            return;
        }
        CompletableFuture<Void> sync = store.inGroup(p, null, null, changes);
        if (sync == null || writes == Writes.GROUPED_UNCONFIRMED) sync = CompletableFuture.completedFuture(null);
        run.waiting.add(new Run.Group(p, run.states.size() - 1, sync));
    }

    /**
     * For every seed and every disk operation of its workload: the process dies at that operation,
     * the power goes out, the store reopens. With {@code ALWAYS}, it must hold exactly the state
     * after some step between the last acknowledged one and the one being made: nothing
     * acknowledged lost, nothing invented, no partial value.
     */
    private static int crashEverywhere(Sync sync, int seeds, boolean deleteJournals) throws IOException {
        return crashEverywhere(sync, seeds, deleteJournals, Writes.ALONE);
    }

    private static int crashEverywhere(Sync sync, int seeds, boolean deleteJournals, Writes writes) throws IOException {
        Logger quiet = Logger.getLogger(MapJournal.class.getName());
        Level level = quiet.getLevel();
        quiet.setLevel(Level.OFF);
        int violations = 0;
        try {
            for (long seed = 1; seed <= seeds; seed++) {
                long operations;
                {
                    SimDisk disk = new SimDisk();
                    Deque<Runnable> tasks = new ArrayDeque<>();
                    try (MapJournal store = open(disk, DIR, sync, 300, tasks)) {
                        store.recover();
                        long before = disk.changes();
                        workload(store, tasks, seed, writes);
                        operations = disk.changes() - before;
                    }
                }
                for (long crashAt = 0; crashAt <= operations; crashAt++) {
                    SimDisk disk = new SimDisk();
                    Deque<Runnable> tasks = new ArrayDeque<>();
                    Run run;
                    disk.tracing = true;
                    try (MapJournal store = open(disk, DIR, sync, 300, tasks)) {
                        store.recover();
                        disk.failAfter(crashAt);
                        run = workload(store, tasks, seed, writes);
                    }
                    disk.powerLoss(new SplittableRandom(seed * 1_000_003 + crashAt));
                    if (deleteJournals) {
                        for (Path part : disk.list(DIR)) {
                            for (Path file : disk.list(part)) {
                                if (file.getFileName().toString().startsWith("log-")) disk.delete(file);
                            }
                        }
                    }
                    try (MapJournal store = open(disk, DIR, sync, 300, new ArrayDeque<>())) {
                        MapJournal.Recovery recovery = store.recover();
                        Map<String, String> recovered = state(store);
                        boolean found;
                        if (sync == Sync.INTERVAL || writes != Writes.ALONE) {
                            // each partition has its own journal: each holds the state after some
                            // step between the last sync and the step being made
                            found = true;
                            for (int p = 0; p < PARTITIONS; p++) {
                                boolean partition = false;
                                for (int i = Math.max(run.synced, run.confirmed[p]);
                                        i <= run.attempted && !partition;
                                        i++) {
                                    partition = only(run.states.get(i), p).equals(only(recovered, p));
                                }
                                found &= partition;
                            }
                        } else {
                            found = false;
                            for (int i = run.acknowledged; i <= run.attempted && !found; i++) {
                                found = run.states.get(i).equals(recovered);
                            }
                        }
                        if (!found || !recovery.damaged().isEmpty()) {
                            violations++;
                            if (sync != Sync.NONE && !deleteJournals && writes != Writes.GROUPED_UNCONFIRMED) {
                                throw new AssertionError("seed " + seed + ", crash at disk operation " + crashAt
                                        + ": recovered " + recovered + "\nacknowledged step " + run.acknowledged
                                        + ": " + run.states.get(run.acknowledged) + "\nattempted step "
                                        + run.attempted + ", damaged " + recovery.damaged() + "\n"
                                        + String.join("\n", disk.trace));
                            }
                        }
                    }
                }
            }
        } finally {
            quiet.setLevel(level);
        }
        return violations;
    }

    private static Map<String, String> only(Map<String, String> state, int partition) {
        Map<String, String> part = new TreeMap<>();
        state.forEach((k, v) -> {
            if (k.startsWith(partition + "/")) part.put(k, v);
        });
        return part;
    }

    @Test
    void nothingAcknowledgedIsLostWhereverTheProcessDiesAndThePowerGoes() throws IOException {
        assertEquals(0, crashEverywhere(Sync.ALWAYS, 30, false));
    }

    /** The disk fails for good at each of its operations, syncs shared by several groups included. */
    @Test
    void nothingConfirmedToAGroupIsLostWhereverTheProcessDiesAndThePowerGoes() throws IOException {
        assertEquals(0, crashEverywhere(Sync.ALWAYS, 30, false, Writes.GROUPED));
    }

    /** Counter-proof: a group is not on the disk before its sync ends. */
    @Test
    void aGroupConfirmedBeforeItsSyncIsLost() throws IOException {
        assertTrue(crashEverywhere(Sync.ALWAYS, 5, false, Writes.GROUPED_UNCONFIRMED) > 0);
    }

    @Test
    void nothingSyncedIsLostWhereverTheProcessDiesAndThePowerGoes() throws IOException {
        assertEquals(0, crashEverywhere(Sync.INTERVAL, 30, false));
    }

    /** Counter-proof: without syncs, a power loss loses acknowledged writes. */
    @Test
    void withoutSyncAPowerLossLosesAcknowledgedWrites() throws IOException {
        assertTrue(crashEverywhere(Sync.NONE, 5, false) > 0);
    }

    /** Counter-proof: without replaying the journals, acknowledged writes are lost. */
    @Test
    void withoutTheJournalsAcknowledgedWritesAreLost() throws IOException {
        assertTrue(crashEverywhere(Sync.ALWAYS, 5, true) > 0);
    }
}
