package io.fginc.legio.persistence;

import io.fginc.legio.spi.BlockStore;
import io.fginc.legio.spi.CorruptBlockException;
import io.fginc.legio.spi.PersistenceProvider;
import io.fginc.legio.spi.PrivateFiles;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;
import java.util.zip.CRC32C;

/**
 * Blocks in files, one per block, under a directory the node owns: {@code <dir>/<partition>/<id>}.
 * They survive a restart of the node.
 *
 * <p>File: {@code magic "LGBK" | version 1 | header length (int) | header | data length (int) | data
 * | CRC-32C of everything before it (int)}. A write goes to {@code <id>.tmp}, is synced, then
 * renamed over {@code <id>} and the directory synced: a crash leaves the previous block or the new
 * one. The next open removes any leftover {@code .tmp} files. A read checks the
 * lengths and the CRC; a damaged file is moved to {@code <dir>/corrupt/} and reported as
 * {@link CorruptBlockException}.
 *
 * <p>The directory is locked while the store is open: a second store on it fails to open.
 */
final class DiskBlockStore implements PersistenceProvider.Blocks {

    private static final System.Logger LOG = System.getLogger(DiskBlockStore.class.getName());

    private static final int MAGIC = 0x4C47424B; // "LGBK"
    private static final byte VERSION = 1;
    /** magic, version, header length, data length, CRC. */
    private static final int OVERHEAD = 4 + 1 + 4 + 4 + 4;
    /** Largest header {@link #headers} accepts: a damaged length must not allocate gigabytes. */
    private static final int MAX_HEADER = 64 * 1024;

    private static final String LOCK_FILE = "store.lock";
    private static final String ALIVE_FILE = "alive";
    private static final String CORRUPT_DIR = "corrupt";
    private static final String TEMP_SUFFIX = ".tmp";

    private final Path dir;
    private final long maxBytes;
    private final boolean sync;
    private final DirectorySync directories;
    // One writer per partition. A failed sync must be retried even if the directory now exists.
    private final Set<Integer> syncedPartitions = ConcurrentHashMap.newKeySet();
    private final FileChannel lockChannel;
    // Operations share ownership of the directory, even reads (they may quarantine a block).
    // Only close needs exclusive access, so different partitions can still perform I/O in parallel.
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
    private final AtomicLong used = new AtomicLong();
    private final AtomicLong count = new AtomicLong();
    private final AtomicLong setAside = new AtomicLong();

    private DiskBlockStore(Path dir, long maxBytes, boolean sync, DirectorySync directories, FileChannel lockChannel) {
        this.dir = dir;
        this.maxBytes = maxBytes;
        this.sync = sync;
        this.directories = directories;
        this.lockChannel = lockChannel;
    }

    /**
     * Opens the store in {@code dir}, created if missing: locks it, removes the temporary files an
     * interrupted write left, and counts the blocks.
     *
     * @param maxBytes writes that would take the blocks past this many bytes fail
     * @param sync     true: force the file and, on POSIX, the directory entries before returning; false leaves
     *                 it to the operating system (faster, a power loss may lose the last writes)
     * @throws IOException when the directory cannot be used, or another store holds it
     */
    public static DiskBlockStore open(Path dir, long maxBytes, boolean sync) throws IOException {
        return open(dir, maxBytes, sync, DiskBlockStore::syncDirectory);
    }

    @FunctionalInterface
    interface DirectorySync {
        void force(Path directory) throws IOException;
    }

    static DiskBlockStore open(Path dir, long maxBytes, boolean sync, DirectorySync force) throws IOException {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be positive: " + maxBytes);
        }
        // The Windows JDK cannot open a directory as a FileChannel. Never swallow a POSIX I/O error.
        DirectorySync directories =
                sync && dir.getFileSystem().supportedFileAttributeViews().contains("posix") ? force : null;
        createRoot(dir.toAbsolutePath(), directories);
        FileChannel channel =
                PrivateFiles.open(dir.resolve(LOCK_FILE), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        FileLock lock;
        try {
            lock = channel.tryLock();
        } catch (OverlappingFileLockException e) {
            lock = null;
        } catch (IOException e) {
            channel.close();
            throw e;
        }
        if (lock == null) {
            channel.close();
            throw new IOException("Block directory " + dir + " is in use by another Legio node");
        }
        DiskBlockStore store = new DiskBlockStore(dir, maxBytes, sync, directories, channel);
        try {
            store.scan();
        } catch (IOException | RuntimeException e) {
            store.close();
            throw e;
        }
        return store;
    }

    /** Make each newly created component reachable from its parent before creating the next one. */
    private static void createRoot(Path dir, DirectorySync directories) throws IOException {
        Path parent = dir.getParent();
        if (directories == null || parent == null || Files.isDirectory(dir)) {
            PrivateFiles.createDirectories(dir);
            return;
        }
        createRoot(parent, directories);
        PrivateFiles.createDirectories(dir);
        try {
            directories.force(parent);
        } catch (IOException failure) {
            // Do not mistake this unconfirmed creation for an existing directory on a retry.
            try {
                Files.delete(dir);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void scan() throws IOException {
        int removed = 0;
        try (DirectoryStream<Path> partitions = Files.newDirectoryStream(dir, Files::isDirectory)) {
            for (Path partition : partitions) {
                if (partitionOf(partition) < 0) {
                    continue;
                }
                try (DirectoryStream<Path> files = Files.newDirectoryStream(partition)) {
                    for (Path file : files) {
                        if (file.getFileName().toString().endsWith(TEMP_SUFFIX)) {
                            Files.deleteIfExists(file);
                            removed++;
                        } else {
                            used.addAndGet(Files.size(file));
                            count.incrementAndGet();
                        }
                    }
                }
            }
        }
        if (removed > 0) {
            int n = removed;
            LOG.log(System.Logger.Level.INFO, () -> "Removed " + n + " block(s) an interrupted write left in " + dir);
        }
    }

    /** The partition a directory under {@link #dir} holds, or -1 for any other directory. */
    private static int partitionOf(Path partitionDir) {
        String name = partitionDir.getFileName().toString();
        if (name.isEmpty() || name.length() > 9 || !name.chars().allMatch(Character::isDigit)) {
            return -1;
        }
        return Integer.parseInt(name);
    }

    /** The directory the store keeps its blocks in. */
    public Path directory() {
        return dir;
    }

    private void beginOperation() throws IOException {
        lifecycle.readLock().lock();
        if (!lockChannel.isOpen()) {
            lifecycle.readLock().unlock();
            throw new IOException("Block store closed: " + dir);
        }
    }

    @Override
    public void write(int partition, String id, byte[] header, byte[] data) throws IOException {
        beginOperation();
        try {
            writeBlock(partition, id, header, data);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private void writeBlock(int partition, String id, byte[] header, byte[] data) throws IOException {
        BlockStore.checkId(id);
        Path folder = dir.resolve(Integer.toString(partition));
        Path file = folder.resolve(id);
        Path temp = folder.resolve(id + TEMP_SUFFIX);
        long size = OVERHEAD + (long) header.length + data.length;
        long previous = sizeOrZero(file);
        long delta = size - previous;
        if (delta > 0 && used.addAndGet(delta) > maxBytes) {
            used.addAndGet(-delta);
            throw new IOException("Block store full: " + maxBytes + " bytes allowed in " + dir + ", " + used.get()
                    + " used, " + size + " more asked");
        }
        boolean done = false;
        try {
            PrivateFiles.createDirectories(folder);
            if (directories != null && !syncedPartitions.contains(partition)) {
                directories.force(dir);
                syncedPartitions.add(partition);
            }
            ByteBuffer head = ByteBuffer.allocate(4 + 1 + 4 + header.length + 4);
            head.putInt(MAGIC)
                    .put(VERSION)
                    .putInt(header.length)
                    .put(header)
                    .putInt(data.length)
                    .flip();
            CRC32C crc = new CRC32C();
            crc.update(head.duplicate());
            crc.update(data);
            ByteBuffer tail =
                    ByteBuffer.allocate(4).putInt((int) crc.getValue()).flip();
            try (FileChannel out = PrivateFiles.open(
                    temp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                writeFully(out, head);
                writeFully(out, ByteBuffer.wrap(data));
                writeFully(out, tail);
                if (sync) {
                    out.force(true);
                }
            }
            publish(temp, file, previous > 0);
            done = true;
        } finally {
            if (!done) {
                if (delta > 0) {
                    used.addAndGet(-delta);
                }
                Files.deleteIfExists(temp);
            }
        }
        if (delta < 0) {
            used.addAndGet(delta);
        }
        if (previous == 0) {
            count.incrementAndGet();
        }
    }

    private static void writeFully(FileChannel out, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            out.write(buffer);
        }
    }

    /** Keep the previous inode until the rename is durable, so a failed write preserves the old bytes. */
    private void publish(Path temp, Path file, boolean replacing) throws IOException {
        if (directories == null) {
            Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            return;
        }
        Path previous = file.resolveSibling(file.getFileName() + ".previous.tmp");
        if (replacing) {
            try {
                Files.createLink(previous, file);
            } catch (UnsupportedOperationException e) {
                throw new IOException("Synchronous block replacement requires hard links in " + file.getParent(), e);
            }
        }
        boolean renamed = false;
        try {
            Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            renamed = true;
            directories.force(file.getParent());
        } catch (IOException failure) {
            if (renamed) {
                try {
                    if (replacing) {
                        Files.move(previous, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                    } else {
                        Files.delete(file);
                    }
                    directories.force(file.getParent());
                } catch (IOException rollback) {
                    failure.addSuppressed(rollback);
                }
            } else if (replacing) {
                removePrevious(previous);
            }
            throw failure;
        }
        if (replacing) {
            removePrevious(previous);
        }
    }

    private static void removePrevious(Path previous) {
        try {
            Files.deleteIfExists(previous);
        } catch (IOException cleanup) {
            // The new block is durable. Open will remove this temporary link.
            LOG.log(System.Logger.Level.WARNING, "Could not remove " + previous, cleanup);
        }
    }

    private static void syncDirectory(Path folder) throws IOException {
        try (FileChannel channel = FileChannel.open(folder, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private static long sizeOrZero(Path file) throws IOException {
        try {
            return Files.size(file);
        } catch (NoSuchFileException e) {
            return 0;
        }
    }

    @Override
    public byte[] read(int partition, String id) throws IOException {
        beginOperation();
        try {
            return readBlock(partition, id);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private byte[] readBlock(int partition, String id) throws IOException {
        BlockStore.checkId(id);
        Path file = dir.resolve(Integer.toString(partition)).resolve(id);
        String problem;
        try (FileChannel in = FileChannel.open(file, StandardOpenOption.READ)) {
            long size = in.size();
            ByteBuffer prefix = ByteBuffer.allocate(4 + 1 + 4);
            problem = readFully(in, prefix);
            if (problem == null) {
                prefix.flip();
                int magic = prefix.getInt();
                byte version = prefix.get();
                int headerLength = prefix.getInt();
                if (magic != MAGIC || version != VERSION) {
                    problem = "not a block file";
                } else if (headerLength < 0 || headerLength > MAX_HEADER || OVERHEAD + (long) headerLength > size) {
                    problem = "bad header length " + headerLength;
                } else {
                    ByteBuffer header = ByteBuffer.allocate(headerLength + 4);
                    problem = readFully(in, header);
                    int dataLength = problem == null ? header.getInt(headerLength) : -1;
                    if (problem == null && OVERHEAD + (long) headerLength + dataLength != size) {
                        problem = "truncated: " + size + " bytes, " + (OVERHEAD + (long) headerLength + dataLength)
                                + " expected";
                    }
                    if (problem == null) {
                        byte[] data = new byte[dataLength];
                        ByteBuffer tail = ByteBuffer.allocate(4);
                        problem = readFully(in, ByteBuffer.wrap(data));
                        if (problem == null) {
                            problem = readFully(in, tail);
                        }
                        if (problem == null) {
                            CRC32C crc = new CRC32C();
                            crc.update(prefix.rewind());
                            crc.update(header.rewind());
                            crc.update(data);
                            if ((int) crc.getValue() != tail.getInt(0)) {
                                problem = "checksum mismatch";
                            } else {
                                return data;
                            }
                        }
                    }
                }
            }
        } catch (NoSuchFileException e) {
            return null;
        }
        String reason = problem;
        // The caller reports it, with what the block was for.
        setAside(partition, id, file, reason, System.Logger.Level.INFO);
        throw new CorruptBlockException("Block " + id + " of partition " + partition + " is damaged: " + reason);
    }

    /** Fills {@code buffer}; returns a problem when the file ends first, else {@code null}. */
    private static String readFully(FileChannel in, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            if (in.read(buffer) < 0) {
                return "file ends early";
            }
        }
        return null;
    }

    /** Moves a damaged file to {@code corrupt/}, out of the block count, so the next read finds no block. */
    private void setAside(int partition, String id, Path file, String reason, System.Logger.Level level) {
        long size;
        try {
            size = Files.size(file);
            Path corrupt = dir.resolve(CORRUPT_DIR);
            PrivateFiles.createDirectories(corrupt);
            Path target = corrupt.resolve(partition + "-" + id + "-" + System.nanoTime());
            Files.move(file, target, StandardCopyOption.ATOMIC_MOVE);
            used.addAndGet(-size);
            count.decrementAndGet();
            setAside.incrementAndGet();
            LOG.log(level, () -> "Damaged block " + file + " (" + reason + ") moved to " + target);
        } catch (NoSuchFileException gone) {
            // removed meanwhile
        } catch (IOException e) {
            LOG.log(System.Logger.Level.WARNING, "Damaged block " + file + " (" + reason + ") could not be moved", e);
        }
    }

    @Override
    public void delete(int partition, String id) throws IOException {
        beginOperation();
        try {
            deleteBlock(partition, id);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private void deleteBlock(int partition, String id) throws IOException {
        BlockStore.checkId(id);
        Path file = dir.resolve(Integer.toString(partition)).resolve(id);
        long size = sizeOrZero(file);
        if (size > 0 && Files.deleteIfExists(file)) {
            used.addAndGet(-size);
            count.decrementAndGet();
        }
    }

    @Override
    public void clear(int partition) throws IOException {
        beginOperation();
        try {
            clearPartition(partition);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private void clearPartition(int partition) throws IOException {
        syncedPartitions.remove(partition);
        Path folder = dir.resolve(Integer.toString(partition));
        if (!Files.isDirectory(folder)) {
            return;
        }
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(folder)) {
            stream.forEach(files::add);
        }
        for (Path file : files) {
            long size = sizeOrZero(file);
            if (Files.deleteIfExists(file) && !file.getFileName().toString().endsWith(TEMP_SUFFIX)) {
                used.addAndGet(-size);
                count.decrementAndGet();
            }
        }
        Files.deleteIfExists(folder);
    }

    @Override
    public void headers(int partition, BiConsumer<String, byte[]> action) throws IOException {
        beginOperation();
        try {
            visitHeaders(partition, action);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private void visitHeaders(int partition, BiConsumer<String, byte[]> action) throws IOException {
        Path folder = dir.resolve(Integer.toString(partition));
        if (!Files.isDirectory(folder)) {
            return;
        }
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(folder)) {
            stream.forEach(files::add);
        }
        for (Path file : files) {
            String id = file.getFileName().toString();
            if (id.endsWith(TEMP_SUFFIX)) {
                continue;
            }
            byte[] header;
            try {
                header = readHeader(file);
            } catch (NoSuchFileException gone) {
                continue;
            } catch (EOFException | CorruptBlockException e) {
                setAside(partition, id, file, e.getMessage(), System.Logger.Level.WARNING);
                continue;
            }
            action.accept(id, header);
        }
    }

    /** The header of a block file, after checking its lengths against the file size (not its CRC). */
    private static byte[] readHeader(Path file) throws IOException {
        try (FileChannel in = FileChannel.open(file, StandardOpenOption.READ)) {
            long size = in.size();
            ByteBuffer prefix = ByteBuffer.allocate(4 + 1 + 4);
            if (readFully(in, prefix) != null) {
                throw new EOFException("file ends early");
            }
            prefix.flip();
            if (prefix.getInt() != MAGIC || prefix.get() != VERSION) {
                throw new CorruptBlockException("not a block file");
            }
            int headerLength = prefix.getInt();
            if (headerLength < 0 || headerLength > MAX_HEADER || OVERHEAD + (long) headerLength > size) {
                throw new CorruptBlockException("bad header length " + headerLength);
            }
            ByteBuffer header = ByteBuffer.allocate(headerLength + 4);
            if (readFully(in, header) != null) {
                throw new EOFException("file ends early");
            }
            int dataLength = header.getInt(headerLength);
            if (OVERHEAD + (long) headerLength + dataLength != size) {
                throw new CorruptBlockException("truncated: " + size + " bytes");
            }
            byte[] bytes = new byte[headerLength];
            header.get(0, bytes);
            return bytes;
        }
    }

    @Override
    public long usedBytes() {
        return used.get();
    }

    @Override
    public long blockCount() {
        return count.get();
    }

    /** Damaged blocks moved to {@code corrupt/} since the store opened. */
    public long setAsideCount() {
        return setAside.get();
    }

    /**
     * When the node using this store was last known alive ({@link #markAlive}), in milliseconds since
     * the epoch; 0 when never recorded.
     */
    public long lastAlive() {
        lifecycle.readLock().lock();
        try {
            return lockChannel.isOpen() ? readLastAlive() : 0;
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private long readLastAlive() {
        Path file = dir.resolve(ALIVE_FILE);
        try {
            String text = Files.readString(file).trim();
            return text.isEmpty() ? 0 : Long.parseLong(text);
        } catch (NoSuchFileException e) {
            return 0;
        } catch (IOException | NumberFormatException e) {
            LOG.log(System.Logger.Level.WARNING, "Unreadable " + file + ": treated as never alive", e);
            return 0;
        }
    }

    /** Records that the node using this store is alive at {@code millis}; see {@link #lastAlive}. */
    public void markAlive(long millis) {
        lifecycle.readLock().lock();
        try {
            if (lockChannel.isOpen()) {
                recordAlive(millis);
            }
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    // The timer and the final heartbeat use the same temporary file.
    private synchronized void recordAlive(long millis) {
        Path file = dir.resolve(ALIVE_FILE);
        Path temp = dir.resolve(ALIVE_FILE + TEMP_SUFFIX);
        try {
            PrivateFiles.replace(temp, file, Long.toString(millis).getBytes(StandardCharsets.US_ASCII));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot record liveness in " + file, e);
        }
    }

    @Override
    public void close() {
        if (lifecycle.getReadHoldCount() != 0) {
            throw new IllegalStateException("Cannot close a block store from its own operation");
        }
        LOG.log(
                System.Logger.Level.DEBUG,
                () -> "Closing " + dir + ", active operations=" + lifecycle.getReadLockCount());
        lifecycle.writeLock().lock();
        try {
            lockChannel.close();
            LOG.log(System.Logger.Level.DEBUG, () -> "Released " + dir);
        } catch (IOException ignored) {
            // the lock goes with the process anyway
        } finally {
            lifecycle.writeLock().unlock();
        }
    }

    @Override
    public String toString() {
        return "disk " + dir;
    }
}
