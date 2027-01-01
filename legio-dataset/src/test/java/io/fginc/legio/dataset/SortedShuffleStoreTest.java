package io.fginc.legio.dataset;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.fginc.legio.dataset.ShuffleStore.OutputId;
import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.dataset.api.SortedRecords;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Sorted map outputs, on the heap and spilled to files. */
class SortedShuffleStoreTest {

    @TempDir
    Path dir;

    @Test
    void aSmallOutputStaysOnTheHeapWithEachBlockSortedByKey() throws Exception {
        try (SortedShuffleStore store = new SortedShuffleStore(dir, 1 << 20)) {
            OutputId id = new OutputId("job", 0, 0, 1);
            ShuffleStore.Writer writer = store.writer(id, 2);
            writer.add(1, key(5), value(1));
            writer.add(0, key(9), value(2));
            writer.add(1, key(2), value(3));
            writer.add(1, key(5), value(4));
            writer.add(0, key(-1), value(5));
            long[] sizes = writer.commit();

            assertEquals(
                    List.of("9=2", "-1=5"), read(store, List.of(ShuffleBlocks.block(store, id, 0))), "unsigned order");
            assertEquals(
                    List.of("2=3", "5=1", "5=4"),
                    read(store, List.of(ShuffleBlocks.block(store, id, 1))),
                    "ties kept in order");
            assertEquals(ShuffleBlocks.block(store, id, 0).length, sizes[0]);
            assertEquals(ShuffleBlocks.block(store, id, 1).length, sizes[1]);
            assertNull(store.directory(), "no file for an output that fits");
            assertEquals(sizes[0] + sizes[1], store.memoryUsed());

            store.release("job");
            assertEquals(0, store.memoryUsed());
            assertNull(ShuffleBlocks.block(store, id, 0));
        }
    }

    @Test
    void spilledPassesAndOutputsAreReadableByTheNodeUserOnly() throws Exception {
        assumeTrue(dir.getFileSystem().supportedFileAttributeViews().contains("posix"), "needs POSIX file permissions");
        Path base = dir.resolve("spill");
        try (SortedShuffleStore store = new SortedShuffleStore(base, 1024)) {
            OutputId id = new OutputId("job", 0, 0, 1);
            ShuffleStore.Writer writer = store.writer(id, 2);
            for (int i = 0; i < 500; i++) {
                writer.add(i % 2, key(i), value(i));
            }
            List<Path> runs;
            try (Stream<Path> files = Files.list(store.directory())) {
                runs = files.toList();
            }
            assertFalse(runs.isEmpty(), "passes spilled before the commit");
            assertPrivate(base);
            writer.commit();
            assertPrivate(base);
        }
    }

    private static void assertPrivate(Path root) throws IOException {
        try (Stream<Path> tree = Files.walk(root)) {
            for (Path path : tree.toList()) {
                String expected = Files.isDirectory(path) ? "rwx------" : "rw-------";
                assertEquals(
                        expected, PosixFilePermissions.toString(Files.getPosixFilePermissions(path)), path.toString());
            }
        }
    }

    @Test
    void releasingOneOutputKeepsTheOthersOfItsJob() throws Exception {
        try (SortedShuffleStore store = new SortedShuffleStore(dir, 1 << 20);
                SortedShuffleStore spilling = new SortedShuffleStore(dir.resolve("spill"), 1024)) {
            for (ShuffleStore s : List.of(store, spilling, new MemoryShuffleStore())) {
                OutputId loser = new OutputId("job", 0, 3, 1);
                OutputId winner = new OutputId("job", 0, 3, 2);
                for (OutputId id : List.of(loser, winner)) {
                    ShuffleStore.Writer writer = s.writer(id, 1);
                    for (int i = 0; i < 200; i++) {
                        writer.add(0, key(i), value(i));
                    }
                    writer.commit();
                }
                long before = s == store ? store.memoryUsed() : 0;

                s.release(loser);
                s.release(new OutputId("job", 0, 9, 1)); // not here: nothing happens

                assertNull(ShuffleBlocks.block(s, loser, 0), s.getClass().getSimpleName());
                assertNotNull(ShuffleBlocks.block(s, winner, 0), s.getClass().getSimpleName());
                assertEquals(java.util.Set.of("job"), s.jobs());
                if (s == store) {
                    assertEquals(before / 2, store.memoryUsed(), "the loser's heap is counted back");
                }
            }
            assertEquals(List.of(".out"), suffixes(spilling.directory()), "the loser's file is deleted");
        }
    }

    @Test
    void aLargeOutputSpillsSortedRunsAndMergesThemIntoOneFile() throws Exception {
        try (SortedShuffleStore store = new SortedShuffleStore(dir, 16 * 1024)) {
            OutputId id = new OutputId("job", 3, 7, 42);
            Random random = new Random(7);
            Map<Integer, List<String>> written = new HashMap<>();
            ShuffleStore.Writer writer = store.writer(id, 3);
            for (int i = 0; i < 20_000; i++) {
                int k = random.nextInt(2_000);
                int p = k % 3;
                writer.add(p, key(k), value(i));
                written.computeIfAbsent(p, x -> new ArrayList<>()).add(k + "=" + i);
            }
            long[] sizes = writer.commit();

            assertTrue(store.spills() > 5, "spilled " + store.spills() + " times");
            assertEquals(0, store.memoryUsed(), "the output lives in its file");
            assertEquals(List.of(".out"), suffixes(store.directory()), "runs deleted, one output file");
            for (int p = 0; p < 3; p++) {
                byte[] block = ShuffleBlocks.block(store, id, p);
                assertEquals(sizes[p], block.length);
                List<String> read = read(store, List.of(block));
                List<String> expected = new ArrayList<>(written.get(p));
                // Sorted by key; the values of one key in the order they were added, across runs.
                expected.sort((a, b) -> Integer.compare(keyOf(a), keyOf(b)));
                assertEquals(expected, read, "partition " + p);
            }

            store.release("job");
            assertEquals(List.of(), suffixes(store.directory()));
        }
    }

    @Test
    void aMergeMustBeAbleToCombineAtLeastTwoRuns() {
        assertThrows(IllegalArgumentException.class, () -> new SortedShuffleStore(dir, 1, 1, Files::newInputStream));
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void manyRunsUseBoundedReadersAndMatchTheStableInMemorySort(int fanIn) throws Exception {
        Readers readers = new Readers();
        try (SortedShuffleStore store = new SortedShuffleStore(dir, 1, fanIn, readers);
                SortedShuffleStore reference = new SortedShuffleStore(dir, 1 << 20)) {
            OutputId id = new OutputId("job", 0, 0, 1);
            ShuffleStore.Writer writer = store.writer(id, 4);
            ShuffleStore.Writer expected = reference.writer(id, 4);
            // 3^5 + 1 runs leave a single trailing run through several passes. Partition 1 is empty.
            for (int i = 0; i < 244; i++) {
                int partition = i % 3 == 0 ? 0 : 2 + i % 2;
                byte[] key = i % 5 == 0 ? null : key(i % 7 - 3);
                writer.add(partition, key, value(i));
                expected.add(partition, key, value(i));
            }
            assertArrayEquals(expected.commit(), writer.commit());
            assertEquals(244, store.spills());
            assertTrue(readers.total > store.spills(), "intermediate runs were read back");
            assertEquals(fanIn, readers.peak);
            assertEquals(0, readers.active);
            assertEquals(0, store.memoryUsed());
            assertEquals(List.of(".out"), suffixes(store.directory()));
            for (int p = 0; p < 4; p++) {
                assertArrayEquals(ShuffleBlocks.block(reference, id, p), ShuffleBlocks.block(store, id, p));
            }
            store.release(id);
            assertEquals(List.of(), suffixes(store.directory()));
        }
    }

    @Test
    void aTruncatedRunDuringAnIntermediateMergeLeavesNoPartialFiles() throws Exception {
        Readers readers = new Readers();
        try (SortedShuffleStore store = new SortedShuffleStore(dir, 1, 2, file -> {
            // Eight spills give four intermediate pairs. Truncate the next pass's first input
            // after its first record, so the failure occurs while writing an intermediate run.
            if (readers.total == 8) {
                byte[] bytes = Files.readAllBytes(file);
                Files.write(file, Arrays.copyOf(bytes, bytes.length - 1));
            }
            return readers.open(file);
        })) {
            OutputId id = new OutputId("job", 0, 0, 1);
            ShuffleStore.Writer writer = store.writer(id, 1);
            for (int i = 0; i < 8; i++) {
                writer.add(0, key(i), value(i));
            }
            UncheckedIOException failure = assertThrows(UncheckedIOException.class, writer::commit);
            assertTrue(failure.getCause() instanceof EOFException);
            assertEquals(0, readers.active);
            assertEquals(0, store.memoryUsed());
            assertNull(ShuffleBlocks.block(store, id, 0));
            assertEquals(List.of(), suffixes(store.directory()));
        }
    }

    @Test
    void failureOpeningAGroupClosesItsEarlierReadersAndRemovesCompletedRuns() throws Exception {
        Readers readers = new Readers();
        try (SortedShuffleStore store = new SortedShuffleStore(dir, 1, 2, file -> {
            if (readers.total == 3) {
                throw new IOException("cannot open fourth run");
            }
            return readers.open(file);
        })) {
            OutputId id = new OutputId("job", 0, 0, 1);
            ShuffleStore.Writer writer = store.writer(id, 1);
            for (int i = 0; i < 5; i++) {
                writer.add(0, key(i), value(i));
            }
            assertEquals(
                    "cannot open fourth run",
                    assertThrows(IOException.class, writer::commit).getMessage());
            assertEquals(0, readers.active);
            assertNull(ShuffleBlocks.block(store, id, 0));
            assertEquals(List.of(), suffixes(store.directory()));
        }
    }

    @Test
    void aFailedCloseAfterTheFinalMergeDiscardsTheOutput() throws Exception {
        Readers readers = new Readers();
        try (SortedShuffleStore store = new SortedShuffleStore(dir, 1, 2, file -> {
            if (readers.total == 4) {
                return new FilterInputStream(readers.open(file)) {
                    @Override
                    public void close() throws IOException {
                        super.close();
                        throw new IOException("cannot close first final reader");
                    }
                };
            }
            return readers.open(file);
        })) {
            OutputId id = new OutputId("job", 0, 0, 1);
            ShuffleStore.Writer writer = store.writer(id, 1);
            for (int i = 0; i < 4; i++) {
                writer.add(0, key(i), value(i));
            }
            assertEquals(
                    "cannot close first final reader",
                    assertThrows(IOException.class, writer::commit).getMessage());
            assertEquals(0, readers.active);
            assertNull(ShuffleBlocks.block(store, id, 0));
            assertEquals(List.of(), suffixes(store.directory()));
        }
    }

    @Test
    void recordsMergeTheBlocksOfSeveralOutputsInKeyOrder() throws Exception {
        try (SortedShuffleStore store = new SortedShuffleStore(dir, 4 * 1024)) {
            List<byte[]> blocks = new ArrayList<>();
            List<Integer> all = new ArrayList<>();
            for (int m = 0; m < 4; m++) {
                OutputId id = new OutputId("job", 0, m, 1);
                ShuffleStore.Writer writer = store.writer(id, 1);
                for (int i = 0; i < 500; i++) {
                    int k = (i * 31 + m * 7) % 300;
                    writer.add(0, key(k), value(m));
                    all.add(k);
                }
                writer.commit();
                blocks.add(ShuffleBlocks.block(store, id, 0));
            }

            SortedRecords records = store.records(ShuffleBlocks.sources(blocks), 16);
            List<Integer> keys = new ArrayList<>();
            int previousKey = -1;
            int previousBlock = -1;
            while (records.hasNext()) {
                Record r = records.next();
                int k = ByteBuffer.wrap(r.key()).getInt();
                int block = ByteBuffer.wrap(r.value()).getInt();
                if (k == previousKey) {
                    assertTrue(block >= previousBlock, "equal keys in the order of the blocks");
                }
                previousKey = k;
                previousBlock = block;
                keys.add(k);
            }
            Collections.sort(all);
            assertEquals(all, keys);
        }
    }

    @Test
    void anOutputWhoseFileIsGoneIsLost() throws Exception {
        try (SortedShuffleStore store = new SortedShuffleStore(dir, 1)) {
            OutputId id = new OutputId("job", 0, 0, 1);
            ShuffleStore.Writer writer = store.writer(id, 2);
            writer.add(0, key(1), value(1));
            writer.add(1, key(2), value(2));
            writer.commit();
            assertNotNull(ShuffleBlocks.block(store, id, 1));

            try (Stream<Path> files = Files.list(store.directory())) {
                for (Path file : files.toList()) {
                    Files.delete(file);
                }
            }

            assertNull(ShuffleBlocks.block(store, id, 0), "a fetch of it fails, and the job computes it again");
            assertFalse(store.jobs().contains("job"), "forgotten");
        }
    }

    @Test
    void anAbortedWriterLeavesNothing() throws Exception {
        Readers readers = new Readers();
        try (SortedShuffleStore store = new SortedShuffleStore(dir, 2048, 2, readers)) {
            OutputId id = new OutputId("job", 0, 0, 1);
            ShuffleStore.Writer writer = store.writer(id, 1);
            for (int i = 0; i < 1_000; i++) {
                writer.add(0, key(i), value(i));
            }
            assertTrue(store.spills() > 2);
            writer.abort();
            writer.abort();

            assertEquals(0, readers.total, "abort discards spills without merging");
            assertNull(ShuffleBlocks.block(store, id, 0));
            assertEquals(0, store.memoryUsed());
            assertEquals(List.of(), suffixes(store.directory()));
            assertThrows(IllegalStateException.class, () -> writer.add(0, key(1), value(1)));
        }
    }

    @Test
    void closeDeletesTheDirectoryAndRefusesNewFiles() throws Exception {
        SortedShuffleStore store = new SortedShuffleStore(dir, 1);
        ShuffleStore.Writer writer = store.writer(new OutputId("job", 0, 0, 1), 1);
        writer.add(0, key(1), value(1));
        writer.commit();
        Path files = store.directory();
        assertTrue(Files.isDirectory(files));
        assertTrue(files.getFileName().toString().startsWith("legio-shuffle-"));

        store.close();

        assertFalse(Files.exists(files));
        assertTrue(store.jobs().isEmpty());
        ShuffleStore.Writer late = store.writer(new OutputId("job", 0, 1, 1), 1);
        assertThrows(IOException.class, () -> {
            late.add(0, key(1), value(1));
            late.commit();
        });
    }

    @Test
    void theMergeHoldsARangeOfEachBlockAtATimeAndAWholeRecordLargerThanIt() throws Exception {
        try (SortedShuffleStore store = new SortedShuffleStore(dir, 1 << 20)) {
            List<byte[]> blocks = new ArrayList<>();
            for (int m = 0; m < 4; m++) {
                OutputId id = new OutputId("job", 0, m, 1);
                ShuffleStore.Writer writer = store.writer(id, 1);
                for (int i = 0; i < 2_000; i++) {
                    writer.add(0, key(i * 4 + m), value(i));
                }
                // One record of 10 000 bytes, ten times the range.
                writer.add(0, key(1_000_000 + m), new byte[10_000]);
                writer.commit();
                blocks.add(ShuffleBlocks.block(store, id, 0));
            }
            int[] served = new int[1];
            int[] largestAsk = new int[1];
            List<ShuffleStore.BlockSource> sources = new ArrayList<>();
            for (byte[] block : blocks) {
                ShuffleStore.BlockSource source = ShuffleBlocks.source(block, Integer.MAX_VALUE);
                sources.add(max -> {
                    largestAsk[0] = Math.max(largestAsk[0], max);
                    byte[] bytes = source.next(max);
                    served[0] += bytes.length;
                    return bytes;
                });
            }

            SortedRecords records = store.records(sources, 1_000);
            assertTrue(records.hasNext());
            assertEquals(4_000, served[0], "the first range of each block, not the blocks");
            int count = 0;
            int previous = -1;
            while (records.hasNext()) {
                Record r = records.next();
                int k = ByteBuffer.wrap(r.key()).getInt();
                assertTrue(k > previous, "in key order");
                previous = k;
                count++;
                assertTrue(
                        served[0] <= 4 * (1_000 + 10_012) + (count * 16),
                        "served " + served[0] + " bytes after " + count + " records");
            }
            assertEquals(8_004, count);
            assertEquals(blocks.stream().mapToInt(b -> b.length).sum(), served[0]);
            assertTrue(
                    largestAsk[0] > 9_000,
                    "the rest of a record larger than the range is asked at once: " + largestAsk[0]);
        }
    }

    @Test
    void aBlockCutShortIsDamaged() throws Exception {
        try (SortedShuffleStore store = new SortedShuffleStore(dir, 1 << 20)) {
            OutputId id = new OutputId("job", 0, 0, 1);
            ShuffleStore.Writer writer = store.writer(id, 1);
            writer.add(0, key(1), value(1));
            writer.add(0, key(2), value(2));
            writer.commit();
            byte[] block = ShuffleBlocks.block(store, id, 0);
            for (int cut = 1; cut < block.length; cut++) {
                if (cut == block.length / 2) {
                    continue; // between the two records: a block of one record
                }
                byte[] shorter = Arrays.copyOf(block, cut);
                SortedRecords records = store.records(ShuffleBlocks.sources(List.of(shorter)), 16);
                java.io.UncheckedIOException e = assertThrows(
                        java.io.UncheckedIOException.class, () -> records.forEachRemaining(r -> {}), "cut at " + cut);
                assertTrue(e.getMessage().contains("Damaged shuffle block"), e.getMessage());
            }
        }
    }

    @Test
    void aBlockThatIsNotSortedIsRefused() throws Exception {
        MemoryShuffleStore unsorted = new MemoryShuffleStore();
        OutputId id = new OutputId("job", 0, 0, 1);
        ShuffleStore.Writer writer = unsorted.writer(id, 1);
        writer.add(0, key(2), value(1));
        writer.add(0, key(1), value(2));
        writer.commit();

        try (SortedShuffleStore store = new SortedShuffleStore(dir, 1024)) {
            SortedRecords records =
                    store.records(ShuffleBlocks.sources(List.of(ShuffleBlocks.block(unsorted, id, 0))), 16);
            assertThrows(IllegalStateException.class, () -> records.forEachRemaining(r -> {}));
        }
    }

    @Test
    void theOrderOfKeysIsUnsignedWithNoKeyFirst() {
        assertTrue(SortedRecords.compare(null, new byte[0]) < 0);
        assertEquals(0, SortedRecords.compare(null, null));
        assertTrue(SortedRecords.compare(new byte[] {1}, new byte[] {(byte) 0xFF}) < 0);
        assertTrue(SortedRecords.compare(new byte[] {1}, new byte[] {1, 0}) < 0);
        assertArrayEquals(new byte[] {0, 0, 0, 7}, key(7));
    }

    private static final class Readers implements SortedShuffleStore.RunInput {
        int active;
        int peak;
        int total;

        @Override
        public InputStream open(Path file) throws IOException {
            InputStream input = Files.newInputStream(file);
            total++;
            peak = Math.max(peak, ++active);
            return new FilterInputStream(input) {
                @Override
                public void close() throws IOException {
                    super.close();
                    active--;
                }
            };
        }
    }

    private static byte[] key(int k) {
        return ByteBuffer.allocate(4).putInt(k).array();
    }

    private static byte[] value(int v) {
        return ByteBuffer.allocate(4).putInt(v).array();
    }

    private static int keyOf(String record) {
        return Integer.parseInt(record.substring(0, record.indexOf('=')));
    }

    private static List<String> read(ShuffleStore store, List<byte[]> blocks) {
        List<String> read = new ArrayList<>();
        store.records(ShuffleBlocks.sources(blocks), 16)
                .forEachRemaining(r -> read.add(ByteBuffer.wrap(r.key()).getInt() + "="
                        + ByteBuffer.wrap(r.value()).getInt()));
        return read;
    }

    private static List<String> suffixes(Path directory) throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            return files.map(f -> {
                        String name = f.getFileName().toString();
                        return name.substring(name.lastIndexOf('.'));
                    })
                    .sorted()
                    .toList();
        }
    }
}
