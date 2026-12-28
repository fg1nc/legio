package io.fginc.legio.dataset;

import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.dataset.api.SortedRecords;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.PrivateFiles;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Map outputs sorted by key, on the heap up to a memory budget and in files beyond it.
 *
 * <p><b>Writing.</b> A writer buffers its records. When the store's budget is spent (the buffers of
 * every writer and the outputs kept on the heap), the writer sorts its buffer by reduce partition
 * then key and writes it to a run file: it spills. At {@link Writer#commit commit}, an output that
 * never spilled and fits in the budget stays on the heap; otherwise the runs are merged into one
 * output file, one block per reduce partition, and deleted. Each block holds its records in key
 * order ({@link SortedRecords#compare}); records of equal keys keep the order they were added in.
 *
 * <p><b>Reading.</b> {@link #read} reads a range of a block of an output, from the heap or from its
 * file. A file that cannot be read any more (deleted, damaged disk) makes the output lost:
 * {@code read} answers {@code null}, the reducer reports a failed fetch and the job computes the
 * output again from its lineage. {@link #records} merges sorted blocks into one
 * {@link SortedRecords} stream, with a cursor on each block that holds one range of it; it fails on a block that is not sorted, as written by another kind
 * of store: every member of a cluster must use this one.
 *
 * <p><b>Files</b> live in a directory of their own, {@code legio-shuffle-*}, created at the first
 * spill under the given parent (default: {@code java.io.tmpdir}) and deleted by {@link #close}.
 * A process that is killed leaves its directory behind; nothing in it is ever read again.
 *
 * <p>The block format is the one of {@link MemoryShuffleStore}: each record as
 * {@code int length | key | int length | value}, length {@code -1} for no key.
 */
public final class SortedShuffleStore implements ShuffleStore, AutoCloseable {

    private static final System.Logger LOG = System.getLogger(SortedShuffleStore.class.getName());

    /** Default {@link #SortedShuffleStore(Path, long) memory budget}: 64 MiB. */
    public static final long DEFAULT_MEMORY = 64L << 20;

    /** Heap counted for a buffered record besides its key and value: the objects that hold it. */
    private static final int RECORD_OVERHEAD = 64;

    private static final int IO_BUFFER = 64 * 1024;

    /** At most this many open run files, input buffers and head records per merging writer. */
    private static final int MERGE_FAN_IN = 32;

    private static final Comparator<Pending> ORDER =
            Comparator.comparingInt(Pending::partition).thenComparing(Pending::key, SortedRecords::compare);

    private final Path parent;
    private final long memory;
    private final int fanIn;
    private final RunInput input;
    private final AtomicLong used = new AtomicLong();
    private final AtomicLong names = new AtomicLong();
    private final AtomicLong spills = new AtomicLong();
    private final ConcurrentMap<OutputId, Output> outputs = new ConcurrentHashMap<>();
    private final Object directoryLock = new Object();

    private Path directory;
    private volatile boolean closed;

    /**
     * @param parent where the directory of the files goes; {@code null}: {@code java.io.tmpdir}
     * @param memory bytes of records kept on the heap before writers spill to files; at least 1
     */
    public SortedShuffleStore(Path parent, long memory) {
        this(parent, memory, MERGE_FAN_IN, Files::newInputStream);
    }

    @FunctionalInterface
    interface RunInput {
        InputStream open(Path file) throws IOException;
    }

    SortedShuffleStore(Path parent, long memory, int fanIn, RunInput input) {
        if (memory < 1) {
            throw new IllegalArgumentException("The shuffle memory must be positive: " + memory);
        }
        if (fanIn < 2) {
            throw new IllegalArgumentException("The shuffle merge needs at least two readers: " + fanIn);
        }
        this.fanIn = fanIn;
        this.input = input;
        this.parent = parent;
        this.memory = memory;
    }

    @Override
    public Writer writer(OutputId id, int partitions) {
        return new SortingWriter(id, partitions);
    }

    @Override
    public Slice read(OutputId id, int partition, long offset, int max) {
        Output output = outputs.get(id);
        if (output == null) {
            return null;
        }
        try {
            long size = output.size(partition);
            if (offset < 0 || offset > size || max < 1) {
                return null;
            }
            return new Slice(size, output.read(partition, offset, (int) Math.min(max, size - offset)));
        } catch (IOException e) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "Shuffle output " + id + " is lost, its file cannot be read: " + e);
            if (outputs.remove(id, output)) {
                output.drop();
            }
            return null;
        }
    }

    @Override
    public SortedRecords records(List<BlockSource> blocks, int range) {
        return new Merge(blocks, range);
    }

    @Override
    public void release(String job) {
        outputs.entrySet().removeIf(e -> {
            if (!e.getKey().job().equals(job)) {
                return false;
            }
            e.getValue().drop();
            return true;
        });
    }

    @Override
    public void release(OutputId id) {
        Output output = outputs.remove(id);
        if (output != null) {
            output.drop();
        }
    }

    @Override
    public Set<String> jobs() {
        return outputs.keySet().stream().map(OutputId::job).collect(Collectors.toUnmodifiableSet());
    }

    /** Drops every output and deletes the files; a writer still running fails. */
    @Override
    public void close() {
        closed = true;
        outputs.values().forEach(Output::drop);
        outputs.clear();
        synchronized (directoryLock) {
            if (directory != null) {
                deleteTree(directory);
                directory = null;
            }
        }
    }

    /** Bytes of records counted on the heap now: writers' buffers and outputs kept in memory. */
    long memoryUsed() {
        return used.get();
    }

    /** How many times a writer wrote its buffer to a run file since this store started. */
    long spills() {
        return spills.get();
    }

    /** The directory of the files; {@code null} before the first spill. */
    Path directory() {
        synchronized (directoryLock) {
            return directory;
        }
    }

    // --- writing ------------------------------------------------------------------------------

    /** A record waiting in a writer's buffer or read back from a run. */
    private record Pending(int partition, byte[] key, byte[] value) {}

    /** A run file: {@code count} records sorted by {@link #ORDER}, each as {@code int partition} then a block record. */
    private record Run(Path file, long count) {}

    private final class SortingWriter implements Writer {
        private final OutputId id;
        private final int partitions;
        private final Deque<Run> runs = new ArrayDeque<>();
        private List<Pending> buffer = new ArrayList<>();
        private long buffered;
        private boolean finished;

        SortingWriter(OutputId id, int partitions) {
            this.id = id;
            this.partitions = partitions;
        }

        @Override
        public void add(int partition, byte[] key, byte[] value) throws IOException {
            if (finished) {
                throw new IllegalStateException("Shuffle output " + id + " is already committed or aborted");
            }
            Objects.checkIndex(partition, partitions);
            buffer.add(new Pending(partition, key, value));
            long cost = length(key) + length(value) + RECORD_OVERHEAD;
            buffered += cost;
            long total = used.addAndGet(cost);
            // Spill once the budget is spent, but never in runs too small to be worth a file.
            if (buffered >= memory || total > memory && buffered >= Math.max(1, memory / 8)) {
                spill();
            }
        }

        @Override
        public long[] commit() throws IOException {
            if (finished) {
                throw new IllegalStateException("Shuffle output " + id + " is already committed or aborted");
            }
            finished = true;
            Output output = null;
            try {
                if (runs.isEmpty() && used.get() <= memory) {
                    output = keepInMemory();
                } else if (runs.isEmpty()) {
                    buffer.sort(ORDER);
                    output = writeFile(buffer.iterator());
                    free();
                } else {
                    spill();
                    compactRuns();
                    try (RunMerge merged = new RunMerge(runs.iterator(), runs.size())) {
                        output = writeFile(merged);
                    }
                    deleteRuns(runs.size());
                }
                if (closed) {
                    throw new IOException("The shuffle store is closed");
                }
                long[] sizes = output.sizes();
                outputs.put(id, output);
                return sizes;
            } catch (IOException | RuntimeException | Error e) {
                // Even a reader failing to close after the last write must not leave an output.
                if (output != null) {
                    output.drop();
                }
                discard();
                throw e;
            }
        }

        @Override
        public void abort() {
            if (!finished) {
                finished = true;
                discard();
            }
        }

        private void discard() {
            free();
            deleteRuns(runs.size());
        }

        private void free() {
            used.addAndGet(-buffered);
            buffered = 0;
            buffer = new ArrayList<>();
        }

        private void spill() throws IOException {
            if (buffer.isEmpty()) {
                return;
            }
            buffer.sort(ORDER);
            writeRun(buffer.iterator());
            spills.incrementAndGet();
            free();
        }

        /**
         * Each pass consumes the old runs from the front and appends the new ones at the back.
         * Merging only consecutive runs keeps ties in insertion order, including a lone tail run.
         */
        private void compactRuns() throws IOException {
            while (runs.size() > fanIn) {
                int remaining = runs.size();
                while (remaining > 1) {
                    int group = Math.min(remaining, fanIn);
                    try (RunMerge merged = new RunMerge(runs.iterator(), group)) {
                        writeRun(merged);
                    }
                    deleteRuns(group);
                    remaining -= group;
                }
                if (remaining == 1) {
                    runs.addLast(runs.removeFirst());
                }
            }
        }

        /** Appends a spill or an intermediate merge, streaming the same format in both cases. */
        private void writeRun(Iterator<Pending> sorted) throws IOException {
            Path file = newFile(".run");
            long count = 0;
            try (DataOutputStream out =
                    new DataOutputStream(new BufferedOutputStream(PrivateFiles.newOutputStream(file), IO_BUFFER))) {
                while (sorted.hasNext()) {
                    Pending r = sorted.next();
                    out.writeInt(r.partition());
                    writeBytes(out, r.key());
                    writeBytes(out, r.value());
                    count++;
                }
            } catch (IOException | RuntimeException | Error e) {
                deleteRun(file);
                throw e;
            }
            runs.addLast(new Run(file, count));
        }

        private Output keepInMemory() throws IOException {
            buffer.sort(ORDER);
            ByteArrayBlocks blocks = new ByteArrayBlocks(partitions);
            for (Pending r : buffer) {
                blocks.add(r);
            }
            byte[][] done = blocks.done();
            long charged = 0;
            for (byte[] block : done) {
                charged += block.length;
            }
            // The output keeps its blocks on the heap: count them in place of the buffer.
            used.addAndGet(charged - buffered);
            buffered = 0;
            buffer = new ArrayList<>();
            return new InMemory(done, charged);
        }

        /** Writes {@code sorted} into a new output file, block after block. */
        private Output writeFile(Iterator<Pending> sorted) throws IOException {
            Path file = newFile(".out");
            long[] offsets = new long[partitions + 1];
            int next = 0;
            long position = 0;
            try (DataOutputStream out =
                    new DataOutputStream(new BufferedOutputStream(PrivateFiles.newOutputStream(file), IO_BUFFER))) {
                while (sorted.hasNext()) {
                    Pending r = sorted.next();
                    while (next <= r.partition()) {
                        offsets[next++] = position;
                    }
                    writeBytes(out, r.key());
                    writeBytes(out, r.value());
                    position += 8L + length(r.key()) + length(r.value());
                }
            } catch (IOException | RuntimeException | Error e) {
                Files.deleteIfExists(file);
                throw e;
            }
            while (next <= partitions) {
                offsets[next++] = position;
            }
            return new OnDisk(file, offsets);
        }

        private void deleteRuns(int count) {
            for (int i = 0; i < count; i++) {
                deleteRun(runs.removeFirst().file());
            }
        }

        private static void deleteRun(Path file) {
            try {
                Files.deleteIfExists(file);
            } catch (IOException e) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Cannot delete shuffle run: " + e.getClass().getSimpleName());
            }
        }
    }

    /** The records of several runs, merged in {@link #ORDER}; equal ones in the order of the runs. */
    private final class RunMerge implements Iterator<Pending>, Closeable {
        private final List<RunReader> readers = new ArrayList<>();
        private final PriorityQueue<RunReader> heads = new PriorityQueue<>(
                Comparator.comparing((RunReader r) -> r.head, ORDER).thenComparingInt(r -> r.index));

        RunMerge(Iterator<Run> runs, int count) throws IOException {
            try {
                for (int i = 0; i < count; i++) {
                    Run run = runs.next();
                    RunReader reader = new RunReader(input.open(run.file()), run.count(), i);
                    readers.add(reader);
                    if (reader.advance()) {
                        heads.add(reader);
                    }
                }
            } catch (IOException | RuntimeException | Error e) {
                try {
                    close();
                } catch (IOException failure) {
                    e.addSuppressed(failure);
                }
                throw e;
            }
        }

        @Override
        public boolean hasNext() {
            return !heads.isEmpty();
        }

        @Override
        public Pending next() {
            RunReader reader = heads.poll();
            if (reader == null) {
                throw new NoSuchElementException();
            }
            Pending head = reader.head;
            try {
                if (reader.advance()) {
                    heads.add(reader);
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return head;
        }

        @Override
        public void close() throws IOException {
            IOException failure = null;
            for (RunReader reader : readers) {
                try {
                    reader.in.close();
                } catch (IOException e) {
                    failure = e;
                }
            }
            if (failure != null) {
                throw failure;
            }
        }
    }

    /** Reads one run back, a record at a time. */
    private static final class RunReader {
        private final DataInputStream in;
        private final int index;
        private long remaining;
        Pending head;

        RunReader(InputStream input, long count, int index) {
            this.in = new DataInputStream(new BufferedInputStream(input, IO_BUFFER));
            this.index = index;
            this.remaining = count;
        }

        boolean advance() throws IOException {
            if (remaining == 0) {
                head = null;
                return false;
            }
            remaining--;
            head = new Pending(in.readInt(), readBytes(in), readBytes(in));
            return true;
        }
    }

    /** Sorted records into one byte array per partition. */
    private static final class ByteArrayBlocks {
        private final ByteArrayOutputStream[] blocks;

        ByteArrayBlocks(int partitions) {
            this.blocks = new ByteArrayOutputStream[partitions];
        }

        void add(Pending r) throws IOException {
            if (blocks[r.partition()] == null) {
                blocks[r.partition()] = new ByteArrayOutputStream();
            }
            DataOutputStream out = new DataOutputStream(blocks[r.partition()]);
            writeBytes(out, r.key());
            writeBytes(out, r.value());
        }

        byte[][] done() {
            byte[][] done = new byte[blocks.length][];
            for (int p = 0; p < blocks.length; p++) {
                done[p] = blocks[p] == null ? new byte[0] : blocks[p].toByteArray();
            }
            return done;
        }
    }

    // --- outputs ------------------------------------------------------------------------------

    /** A committed output. */
    private sealed interface Output permits InMemory, OnDisk {
        long size(int partition);

        /** {@code length} bytes of block {@code partition} from {@code offset}, all within the block. */
        byte[] read(int partition, long offset, int length) throws IOException;

        long[] sizes();

        /** Gives its heap or its file back. */
        void drop();
    }

    private final class InMemory implements Output {
        private final byte[][] blocks;
        private final long charged;
        private boolean dropped;

        InMemory(byte[][] blocks, long charged) {
            this.blocks = blocks;
            this.charged = charged;
        }

        @Override
        public long size(int partition) {
            return blocks[partition].length;
        }

        @Override
        public byte[] read(int partition, long offset, int length) {
            return Arrays.copyOfRange(blocks[partition], (int) offset, (int) offset + length);
        }

        @Override
        public long[] sizes() {
            long[] sizes = new long[blocks.length];
            for (int p = 0; p < blocks.length; p++) {
                sizes[p] = blocks[p].length;
            }
            return sizes;
        }

        @Override
        public synchronized void drop() {
            if (!dropped) {
                dropped = true;
                used.addAndGet(-charged);
            }
        }
    }

    private record OnDisk(Path file, long[] offsets) implements Output {
        @Override
        public long size(int partition) {
            return offsets[partition + 1] - offsets[partition];
        }

        @Override
        public byte[] read(int partition, long offset, int length) throws IOException {
            long start = offsets[partition] + offset;
            ByteBuffer bytes = ByteBuffer.allocate(length);
            try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
                while (bytes.hasRemaining()) {
                    if (channel.read(bytes, start + bytes.position()) < 0) {
                        throw new EOFException("Shuffle file " + file + " is shorter than its index");
                    }
                }
            }
            return bytes.array();
        }

        @Override
        public long[] sizes() {
            long[] sizes = new long[offsets.length - 1];
            for (int p = 0; p < sizes.length; p++) {
                sizes[p] = offsets[p + 1] - offsets[p];
            }
            return sizes;
        }

        @Override
        public void drop() {
            try {
                Files.deleteIfExists(file);
            } catch (IOException e) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Cannot delete shuffle file: " + e.getClass().getSimpleName());
            }
        }
    }

    // --- reading ------------------------------------------------------------------------------

    /**
     * The records of sorted blocks merged by key; equal keys in the order of the blocks. Each block
     * is read by its cursor as the merge reaches it: the first record of each is read at the first
     * {@link #hasNext}.
     */
    private static final class Merge implements SortedRecords {
        private final PriorityQueue<Cursor> heads =
                new PriorityQueue<>(Comparator.comparing((Cursor c) -> c.key, SortedRecords::compare)
                        .thenComparingInt(c -> c.index));
        private List<Cursor> unopened;

        Merge(List<BlockSource> blocks, int range) {
            unopened = new ArrayList<>(blocks.size());
            for (int i = 0; i < blocks.size(); i++) {
                unopened.add(new Cursor(new BlockRecords(blocks.get(i), range), i));
            }
        }

        @Override
        public boolean hasNext() {
            if (unopened != null) {
                List<Cursor> cursors = unopened;
                unopened = null;
                for (Cursor cursor : cursors) {
                    if (cursor.advance()) {
                        heads.add(cursor);
                    }
                }
            }
            return !heads.isEmpty();
        }

        @Override
        public Record next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            Cursor cursor = heads.poll();
            Record record = new Record(cursor.key, cursor.value);
            if (cursor.advance()) {
                heads.add(cursor);
            }
            return record;
        }
    }

    /** One block, read a record at a time. */
    private static final class Cursor {
        private final BlockRecords block;
        private final int index;
        private boolean started;
        byte[] key;
        byte[] value;

        Cursor(BlockRecords block, int index) {
            this.block = block;
            this.index = index;
        }

        boolean advance() {
            byte[] previous = key;
            Record record;
            try {
                record = block.next();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            if (record == null) {
                return false;
            }
            key = record.key();
            value = record.value();
            if (started && SortedRecords.compare(previous, key) > 0) {
                throw new IllegalStateException(
                        "A shuffle block is not sorted by key: every member must use the same shuffle store");
            }
            started = true;
            return true;
        }
    }

    // --- files --------------------------------------------------------------------------------

    private Path newFile(String suffix) throws IOException {
        synchronized (directoryLock) {
            if (closed) {
                throw new IOException("The shuffle store is closed");
            }
            if (directory == null) {
                Path base = parent != null ? parent : Path.of(System.getProperty("java.io.tmpdir"));
                PrivateFiles.createDirectories(base);
                directory = PrivateFiles.createTempDirectory(base, "legio-shuffle-");
                LOG.log(System.Logger.Level.DEBUG, () -> "Shuffle outputs spill to disk");
            }
            return directory.resolve(names.incrementAndGet() + suffix);
        }
    }

    private static void deleteTree(Path root) {
        try (Stream<Path> paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException e) {
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Cannot delete temporary file: "
                                    + e.getClass().getSimpleName());
                }
            });
        } catch (IOException | UncheckedIOException e) {
            LOG.log(System.Logger.Level.WARNING, () -> "Cannot delete the shuffle files in " + root + ": " + e);
        }
    }

    private static int length(byte[] bytes) {
        return bytes == null ? 0 : bytes.length;
    }

    private static void writeBytes(DataOutputStream out, byte[] bytes) throws IOException {
        if (bytes == null) {
            out.writeInt(-1);
        } else {
            out.writeInt(bytes.length);
            out.write(bytes);
        }
    }

    private static byte[] readBytes(DataInputStream in) throws IOException {
        int n = in.readInt();
        if (n == -1) {
            return null;
        }
        byte[] bytes = new byte[BoundedInput.checked(in, n, 1)];
        in.readFully(bytes);
        return bytes;
    }
}
