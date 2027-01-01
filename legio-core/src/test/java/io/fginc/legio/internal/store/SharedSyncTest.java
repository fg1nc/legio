package io.fginc.legio.internal.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.sim.SimDisk;
import io.fginc.legio.spi.MapJournal;
import io.fginc.legio.spi.MapJournal.Sync;
import io.fginc.legio.spi.PersistenceProvider;
import io.fginc.legio.spi.Versioned;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

/**
 * The groups of a journal that syncs every change: each waits for the sync that covers it, which starts when the
 * test runs the background task.
 */
class SharedSyncTest {

    private static final Path DIR = Path.of("/data/maps");
    private static final String MAP = "kept";

    private final SimDisk disk = new SimDisk();
    private final Deque<Runnable> tasks = new ArrayDeque<>();

    private MapJournal open(Sync sync, long logBytes) throws IOException {
        tasks.clear();
        MapJournal store = PersistenceProvider.load()
                .openJournal(
                        new InMemoryPartitionStore(2),
                        disk,
                        new MapJournal.Settings(DIR, sync, logBytes),
                        2,
                        MAP::equals,
                        tasks::add,
                        () -> 1_000L);
        store.recover();
        return store;
    }

    private MapJournal open() throws IOException {
        return open(Sync.ALWAYS, 1 << 20);
    }

    private static byte[] key(String k) {
        return k.getBytes(StandardCharsets.UTF_8);
    }

    private long time;

    private CompletableFuture<Void> set(MapJournal store, int partition, String key, String value) {
        Versioned v = new Versioned(value.getBytes(StandardCharsets.UTF_8), ++time, "w");
        return store.inGroup(partition, MAP, key(key), () -> store.put(partition, MAP, key(key), v));
    }

    private static CompletableFuture<Void> read(MapJournal store, int partition, String key) {
        return store.inGroup(partition, MAP, key(key), () -> store.get(partition, MAP, key(key)));
    }

    private static String value(MapJournal store, int partition, String key) {
        Versioned v = store.get(partition, MAP, key(key));
        return v == null ? null : new String(v.value(), StandardCharsets.UTF_8);
    }

    private void runTasks() {
        while (!tasks.isEmpty()) tasks.poll().run();
    }

    private static void assertNotKept(CompletableFuture<Void> sync) {
        assertTrue(sync.isCompletedExceptionally());
        assertTrue(assertThrows(CompletionException.class, sync::join).getCause() instanceof UncheckedIOException);
    }

    @Test
    void theGroupsOfAPartitionShareOneSync() throws IOException {
        try (MapJournal store = open()) {
            store.put(0, MAP, key("first"), new Versioned(key("x"), 1, "w")); // opens the journal
            long before = disk.forces();
            List<CompletableFuture<Void>> waiting = new ArrayList<>();
            for (int i = 0; i < 20; i++) waiting.add(set(store, 0, "k" + i, "v" + i));
            assertEquals(before, disk.forces());
            assertEquals("v7", value(store, 0, "k7"), "readable by the next callers of the partition");
            waiting.forEach(sync -> assertFalse(sync.isDone()));
            assertEquals(1, tasks.size());
            runTasks();
            waiting.forEach(sync -> assertTrue(sync.isDone() && !sync.isCompletedExceptionally()));
            assertEquals(before + 1, disk.forces(), "one sync for 20 groups");
        }
        disk.powerLoss(() -> 0L); // discard every unsynced byte
        try (MapJournal store = open()) {
            for (int i = 0; i < 20; i++) assertEquals("v" + i, value(store, 0, "k" + i));
        }
    }

    /** Groups that end while a sync runs wait for the next one: theirs may have missed it. */
    @Test
    void aGroupThatEndsDuringASyncWaitsForTheNextOne() throws IOException {
        List<CompletableFuture<Void>> during = new ArrayList<>();
        try (MapJournal store = open()) {
            store.put(0, MAP, key("first"), new Versioned(key("x"), 1, "w"));
            CompletableFuture<Void> first = set(store, 0, "a", "1");
            boolean[] met = {false};
            disk.onForce(() -> {
                if (met[0]) {
                    assertTrue(first.isDone());
                    during.forEach(sync -> assertFalse(sync.isDone()));
                    return;
                }
                met[0] = true;
                assertEquals(first, read(store, 0, "a"), "a reader waits for the same sync");
                during.add(set(store, 0, "b", "2"));
                during.add(set(store, 0, "a", "3"));
                during.add(read(store, 0, "a"));
                assertNull(read(store, 0, "first"), "the entry is on the disk: nothing to wait for");
            });
            long before = disk.forces();
            runTasks();
            disk.onForce(null);
            assertTrue(met[0]);
            assertEquals(before + 2, disk.forces());
            during.forEach(sync -> assertTrue(sync.isDone() && !sync.isCompletedExceptionally()));
            assertNull(read(store, 0, "a"));
        }
    }

    @Test
    void aFailedSyncReachesEveryGroupItCoversAndThoseAfterIt() throws IOException {
        try (MapJournal store = open()) {
            set(store, 0, "a", "old");
            set(store, 1, "other", "1");
            runTasks();
            CompletableFuture<Void> first = set(store, 0, "a", "new");
            CompletableFuture<Void> second = set(store, 0, "b", "new");
            List<CompletableFuture<Void>> during = new ArrayList<>();
            disk.onForce(() -> {
                if (during.isEmpty()) during.add(set(store, 0, "c", "new"));
            });
            disk.failNextForce();
            runTasks();
            disk.onForce(null);
            assertNotKept(first);
            assertNotKept(second);
            assertNotKept(during.getFirst());
            assertNotNull(store.failure());
            assertNotKept(read(store, 0, "a"));
            assertNotKept(store.inGroup(0, null, null, () -> {}));
            assertNull(read(store, 1, "other"), "an entry on the disk is read as before");
            assertThrows(UncheckedIOException.class, () -> set(store, 0, "d", "later"));
            assertThrows(UncheckedIOException.class, () -> set(store, 1, "d", "later"));
            assertTrue(tasks.isEmpty());
        }
        try (MapJournal store = open()) { // the disk kept every byte written
            assertEquals("old", value(store, 0, "a"));
            assertNull(value(store, 0, "b"));
            assertNull(value(store, 0, "c"));
            assertEquals("1", value(store, 1, "other"));
        }
    }

    /** A change made on its own, a batch, a snapshot, a graceful stop and a copy that goes sync what groups wait for. */
    @Test
    void whateverSyncsOrClosesTheJournalAnswersTheGroups() throws IOException {
        List<java.util.function.Consumer<MapJournal>> others = List.of(
                store -> store.put(0, MAP, key("alone"), new Versioned(key("x"), ++time, "w")),
                store -> store.inBatch(0, () -> store.put(0, MAP, key("b"), new Versioned(key("x"), ++time, "w"))),
                store -> store.inGroup(0, MAP, null, () -> store.removeMap(0, MAP)),
                store -> assertTrue(store.syncDirty()),
                store -> store.clear(0));
        for (var other : others) {
            try (MapJournal store = open()) {
                CompletableFuture<Void> waiting = set(store, 0, "k", "v");
                other.accept(store);
                assertNull(read(store, 0, "k"), "nothing left to sync");
                long forces = disk.forces();
                runTasks();
                assertTrue(waiting.isDone() && !waiting.isCompletedExceptionally());
                assertEquals(forces, disk.forces());
            }
        }
    }

    @Test
    void aSnapshotSyncsTheJournalItCloses() throws IOException {
        try (MapJournal store = open(Sync.ALWAYS, 200)) {
            List<CompletableFuture<Void>> waiting = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                waiting.add(set(store, 0, "k" + i, "v" + i));
                if (i % 7 == 0) runTasks();
            }
            runTasks();
            assertTrue(store.stats().snapshots() > 1);
            for (CompletableFuture<Void> sync : waiting)
                assertTrue(sync == null || sync.isDone() && !sync.isCompletedExceptionally());
        }
        disk.powerLoss(() -> 0L);
        try (MapJournal store = open()) {
            for (int i = 0; i < 30; i++) assertEquals("v" + i, value(store, 0, "k" + i));
        }
    }

    /** The change is in memory by then: it must not pass for refused. */
    @Test
    void aSnapshotThatCannotSyncTheJournalLeavesTheChangeInDoubt() throws IOException {
        try (MapJournal store = open(Sync.ALWAYS, 200)) {
            set(store, 0, "first", "1"); // opens the journal
            runTasks();
            disk.failNextForce();
            CompletableFuture<Void> waiting = set(store, 0, "k", "v".repeat(300)); // closes it for a snapshot
            runTasks();
            assertNotKept(waiting);
            assertNotKept(read(store, 0, "k"));
            assertEquals(0, store.stats().snapshots());
        }
        disk.powerLoss(() -> 0L);
        try (MapJournal store = open()) {
            assertEquals("1", value(store, 0, "first"));
            assertNull(value(store, 0, "k"));
        }
    }

    /** As after a crash: nothing says that what was not synced is kept. */
    @Test
    void aJournalClosedWithoutASyncConfirmsNothing() throws IOException {
        CompletableFuture<Void> waiting;
        try (MapJournal store = open()) {
            waiting = set(store, 0, "k", "v");
        }
        runTasks();
        assertNotKept(waiting);
    }

    @Test
    void aGroupInsideABatchOrAGroupIsCoveredByTheOuterOne() throws IOException {
        try (MapJournal store = open()) {
            store.inBatch(0, () -> assertNull(set(store, 0, "a", "1")));
            assertNull(read(store, 0, "a"), "synced at the end of the batch");
            CompletableFuture<Void> outer = store.inGroup(0, null, null, () -> assertNull(set(store, 0, "b", "1")));
            assertFalse(outer.isDone());
            runTasks();
            outer.join();
        }
    }

    @Test
    void aGroupThatFailsLeavesNothingUnsynced() throws IOException {
        try (MapJournal store = open()) {
            CompletableFuture<Void> before = set(store, 0, "a", "1");
            assertThrows(
                    IllegalStateException.class,
                    () -> store.inGroup(0, MAP, key("b"), () -> {
                        set(store, 0, "b", "2");
                        throw new IllegalStateException("stopped in the middle");
                    }));
            disk.powerLoss(() -> 0L);
            runTasks();
            assertTrue(before.isDone() && !before.isCompletedExceptionally());
        }
        try (MapJournal store = open()) {
            assertEquals("1", value(store, 0, "a"));
            assertEquals("2", value(store, 0, "b"));
        }
    }

    @Test
    void withoutASyncPerChangeThereIsNothingToWaitFor() throws IOException {
        for (Sync sync : List.of(Sync.INTERVAL, Sync.NONE)) {
            try (MapJournal store = open(sync, 1 << 20)) {
                assertNull(set(store, 0, "k", "v"));
                assertArrayEquals(key("v"), store.get(0, MAP, key("k")).value());
            }
        }
    }
}
