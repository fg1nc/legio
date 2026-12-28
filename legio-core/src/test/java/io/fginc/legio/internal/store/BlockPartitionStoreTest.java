package io.fginc.legio.internal.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.BlockStore;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.PersistenceProvider;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BlockPartitionStoreTest {

    private static final String BLOCKS = "files/blocks";

    @TempDir
    Path dir;

    private static byte[] key(String k) {
        return k.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] bytes(int size, long seed) {
        byte[] b = new byte[size];
        new SplittableRandom(seed).nextBytes(b);
        return b;
    }

    private static BlockPartitionStore over(BlockStore blocks) {
        return new BlockPartitionStore(new InMemoryPartitionStore(4), blocks, BLOCKS::equals);
    }

    @Test
    void blockValuesLiveInTheBlockStoreOthersInMemory() {
        MemoryBlockStore blocks = new MemoryBlockStore();
        BlockPartitionStore store = over(blocks);
        store.put(1, BLOCKS, key("c:0"), new Versioned(bytes(5000, 1), 10, "w"));
        store.put(1, "meta", key("n"), new Versioned(bytes(10, 2), 11, "w"));
        assertEquals(1, blocks.blockCount());
        assertArrayEquals(bytes(5000, 1), store.get(1, BLOCKS, key("c:0")).value());
        assertArrayEquals(bytes(10, 2), store.get(1, "meta", key("n")).value());
        assertTrue(store.estimatedBytes(1, BLOCKS) < 1000, "the heap holds a reference only");
        List<StoredEntry> all = new ArrayList<>();
        store.forEach(1, all::add);
        assertEquals(2, all.size());
        assertTrue(
                all.stream().anyMatch(e -> e.map().equals(BLOCKS) && e.value().value().length == 5000));
    }

    @Test
    void versionsComeWithoutReadingBlocks() {
        AtomicInteger reads = new AtomicInteger();
        MemoryBlockStore memory = new MemoryBlockStore();
        BlockStore counting = new Counting(memory, reads);
        BlockPartitionStore store = over(counting);
        byte[] data = bytes(5000, 1);
        store.put(0, BLOCKS, key("c:0"), new Versioned(data, 10, "w"));
        store.put(0, "meta", key("n"), new Versioned(bytes(10, 2), 11, "w"));
        List<EntryVersion> versions = new ArrayList<>();
        store.forEachVersion(0, versions::add);
        assertEquals(0, reads.get());
        EntryVersion block = versions.stream()
                .filter(v -> v.map().equals(BLOCKS))
                .findFirst()
                .orElseThrow();
        assertEquals(5000, block.length());
        assertArrayEquals(BlockPartitionStore.sha256(data), block.digest());
        EntryVersion meta = versions.stream()
                .filter(v -> v.map().equals("meta"))
                .findFirst()
                .orElseThrow();
        assertNull(meta.digest());
        assertEquals(10, meta.length());
    }

    @Test
    void removalsAndClearsDeleteTheBlocks() {
        MemoryBlockStore blocks = new MemoryBlockStore();
        BlockPartitionStore store = over(blocks);
        store.put(0, BLOCKS, key("a"), new Versioned(bytes(100, 1), 10, "w"));
        store.put(0, BLOCKS, key("b"), new Versioned(bytes(100, 2), 10, "w"));
        store.put(2, BLOCKS, key("c"), new Versioned(bytes(100, 3), 10, "w"));
        store.put(0, BLOCKS, key("a"), new Versioned(null, 11, "w"));
        assertTrue(store.get(0, BLOCKS, key("a")).removed());
        assertEquals(2, blocks.blockCount());
        store.remove(0, BLOCKS, key("b"));
        assertEquals(1, blocks.blockCount());
        store.clear(2);
        assertEquals(0, blocks.blockCount());
        assertTrue(store.isEmpty(2));
    }

    @Test
    void discardingTheBlocksKeepsTheOtherMaps() {
        MemoryBlockStore blocks = new MemoryBlockStore();
        BlockPartitionStore store = over(blocks);
        store.put(0, BLOCKS, key("a"), new Versioned(bytes(100, 1), 10, "w"));
        store.put(0, BLOCKS, key("b"), new Versioned(null, 11, "w"));
        store.put(0, "orders", key("o"), new Versioned(bytes(10, 2), 12, "w"));
        store.discardBlocks(0);
        assertEquals(0, blocks.blockCount());
        assertNull(store.get(0, BLOCKS, key("a")));
        assertNull(store.get(0, BLOCKS, key("b")), "the tombstones of the blocks go too");
        assertArrayEquals(bytes(10, 2), store.get(0, "orders", key("o")).value());
        assertEquals(Set.of("orders"), store.maps(0));
    }

    @Test
    void theSameVersionIsNotWrittenTwice() {
        AtomicInteger writes = new AtomicInteger();
        BlockPartitionStore store = over(new Counting(new MemoryBlockStore(), new AtomicInteger()) {
            @Override
            public void write(int partition, String id, byte[] header, byte[] data) throws IOException {
                writes.incrementAndGet();
                super.write(partition, id, header, data);
            }
        });
        store.put(0, BLOCKS, key("a"), new Versioned(bytes(100, 1), 10, "w"));
        store.put(0, BLOCKS, key("a"), new Versioned(bytes(100, 1), 10, "w"));
        assertEquals(1, writes.get());
        store.put(0, BLOCKS, key("a"), new Versioned(bytes(100, 1), 11, "w"));
        assertEquals(2, writes.get());
    }

    @Test
    void aRestartedStoreFindsItsBlocksAgain() throws IOException {
        Expiry expiry = new Expiry(0, 0);
        try (PersistenceProvider.Blocks disk = PersistenceProvider.load().openBlocks(dir, Long.MAX_VALUE, true)) {
            BlockPartitionStore store = over(disk);
            store.put(3, BLOCKS, key("c:0"), new Versioned(bytes(5000, 1), 10, "w", expiry));
            store.put(3, BLOCKS, key("c:1"), new Versioned(bytes(7, 2), 12, "v", expiry));
            store.put(3, BLOCKS, key("c:2"), new Versioned(bytes(7, 3), 12, "v", expiry));
            store.put(3, BLOCKS, key("c:2"), new Versioned(null, 13, "v"));
        }
        try (PersistenceProvider.Blocks disk = PersistenceProvider.load().openBlocks(dir, Long.MAX_VALUE, true)) {
            BlockPartitionStore store = over(disk);
            assertEquals(2, store.recover(4));
            Versioned first = store.get(3, BLOCKS, key("c:0"));
            assertArrayEquals(bytes(5000, 1), first.value());
            assertEquals(10, first.timestamp());
            assertEquals("w", first.writer());
            Versioned second = store.get(3, BLOCKS, key("c:1"));
            assertEquals(12, second.timestamp());
            assertEquals("v", second.writer());
            assertNull(store.get(3, BLOCKS, key("c:2")), "a removed block is gone, its marker with the old run");
        }
    }

    @Test
    void aDamagedBlockIsDroppedAndReported() throws IOException {
        try (PersistenceProvider.Blocks disk = PersistenceProvider.load().openBlocks(dir, Long.MAX_VALUE, true)) {
            BlockPartitionStore store = over(disk);
            store.put(1, BLOCKS, key("c:0"), new Versioned(bytes(5000, 1), 10, "w"));
            Path file = dir.resolve("1").resolve(BlockPartitionStore.idOf(BLOCKS, key("c:0")));
            try (RandomAccessFile raw = new RandomAccessFile(file.toFile(), "rw")) {
                raw.seek(3000);
                raw.write(raw.read() ^ 1);
            }
            assertNull(store.get(1, BLOCKS, key("c:0")), "as if never stored here");
            assertNull(store.get(1, BLOCKS, key("c:0")));
            assertEquals(1, store.damagedBlocks());
            assertTrue(store.isEmpty(1));
            // Another copy brings it back.
            store.put(1, BLOCKS, key("c:0"), new Versioned(bytes(5000, 1), 10, "w"));
            assertNotNull(store.get(1, BLOCKS, key("c:0")));
        }
    }

    @Test
    void aWriteTheBlockStoreRefusesChangesNothing() {
        BlockPartitionStore store = over(new MemoryBlockStore(1000));
        store.put(0, BLOCKS, key("a"), new Versioned(bytes(600, 1), 10, "w"));
        assertThrows(
                UncheckedIOException.class,
                () -> store.put(0, BLOCKS, key("b"), new Versioned(bytes(600, 2), 11, "w")));
        assertNull(store.get(0, BLOCKS, key("b")));
        assertArrayEquals(bytes(600, 1), store.get(0, BLOCKS, key("a")).value());
    }

    @Test
    void versionsAndSizesComeFromTheInnerVersionScanWithoutCopyingValues() {
        List<String> scans = new ArrayList<>();
        BlockPartitionStore store = new BlockPartitionStore(
                new ValueScans(new InMemoryPartitionStore(4), scans), new MemoryBlockStore(), BLOCKS::equals);
        store.put(0, BLOCKS, key("c:0"), new Versioned(bytes(5000, 1), 10, "w"));
        store.put(0, BLOCKS, key("c:1"), new Versioned(null, 11, "w"));
        store.put(0, "meta", key("n"), new Versioned(bytes(10, 2), 12, "w"));
        store.put(0, "meta", key("gone"), new Versioned(null, 13, "w"));
        List<EntryVersion> versions = new ArrayList<>();
        store.forEachVersion(0, versions::add);
        assertEquals(4, versions.size());
        assertEquals(
                5000,
                versions.stream()
                        .filter(v -> v.map().equals(BLOCKS) && !v.removed())
                        .findFirst()
                        .orElseThrow()
                        .length());
        assertEquals(key("c:0").length + 5000, store.liveBytes(0, BLOCKS), "a block counts for its length");
        assertEquals(key("n").length + 10, store.liveBytes(0, "meta"));
        assertEquals(List.of(BLOCKS, BLOCKS), scans, "only the references of the block map are read");
    }

    /** A store recording the scans that hand out values: the whole partition, or the named map. */
    private record ValueScans(PartitionStore inner, List<String> scans) implements PartitionStore {
        @Override
        public Versioned get(int partition, String map, byte[] key) {
            return inner.get(partition, map, key);
        }

        @Override
        public void put(int partition, String map, byte[] key, Versioned value) {
            inner.put(partition, map, key, value);
        }

        @Override
        public void forEach(int partition, Consumer<StoredEntry> action) {
            scans.add("*");
            inner.forEach(partition, action);
        }

        @Override
        public void forEach(int partition, String map, Consumer<StoredEntry> action) {
            scans.add(map);
            inner.forEach(partition, map, action);
        }

        @Override
        public void forEachVersion(int partition, Consumer<EntryVersion> action) {
            List<StoredEntry> all = new ArrayList<>();
            inner.forEach(partition, all::add);
            all.forEach(e -> action.accept(EntryVersion.of(e)));
        }

        @Override
        public Set<String> maps(int partition) {
            return inner.maps(partition);
        }

        @Override
        public int liveCount(int partition, String map) {
            return inner.liveCount(partition, map);
        }

        @Override
        public long liveBytes(int partition, String map) {
            return inner.liveBytes(partition, map);
        }

        @Override
        public void removeIf(int partition, Predicate<StoredEntry> filter) {
            inner.removeIf(partition, filter);
        }

        @Override
        public void removeMap(int partition, String map) {
            inner.removeMap(partition, map);
        }

        @Override
        public void clear(int partition) {
            inner.clear(partition);
        }

        @Override
        public boolean isEmpty(int partition) {
            return inner.isEmpty(partition);
        }
    }

    /** A block store counting its reads. */
    private static class Counting implements BlockStore {
        private final BlockStore delegate;
        private final AtomicInteger reads;

        Counting(BlockStore delegate, AtomicInteger reads) {
            this.delegate = delegate;
            this.reads = reads;
        }

        @Override
        public void write(int partition, String id, byte[] header, byte[] data) throws IOException {
            delegate.write(partition, id, header, data);
        }

        @Override
        public byte[] read(int partition, String id) throws IOException {
            reads.incrementAndGet();
            return delegate.read(partition, id);
        }

        @Override
        public void delete(int partition, String id) throws IOException {
            delegate.delete(partition, id);
        }

        @Override
        public void clear(int partition) throws IOException {
            delegate.clear(partition);
        }

        @Override
        public void headers(int partition, BiConsumer<String, byte[]> action) throws IOException {
            delegate.headers(partition, action);
        }

        @Override
        public long usedBytes() {
            return delegate.usedBytes();
        }

        @Override
        public long blockCount() {
            return delegate.blockCount();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
