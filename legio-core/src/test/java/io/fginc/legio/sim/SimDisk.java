package io.fginc.legio.sim;

import io.fginc.legio.spi.StorageDisk;
import java.io.ByteArrayInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.random.RandomGenerator;

/**
 * A disk in memory that keeps apart what a process sees and what would survive a power loss, as
 * POSIX file systems do: appended bytes survive once the file is forced, a creation, rename or
 * deletion once its directory is synced.
 *
 * <ul>
 *   <li>{@link #powerLoss} keeps, of what was not synced, a random prefix of the directory changes
 *       (in the order they were made) and of each file's appended bytes, cutting records in the
 *       middle as a real crash does.</li>
 *   <li>{@link #failAfter} makes the {@code n}-th change and every later one fail, as a process
 *       that dies there: a test then cuts the power and reopens, once per possible crash point.</li>
 *   <li>{@link #failNextForce} makes one file sync fail while the disk goes on working.</li>
 * </ul>
 *
 * <p>A process crash without power loss loses nothing: the next process sees what the last one
 * wrote. Thread-safe (every method synchronized); paths are plain keys, nothing touches the
 * machine's disk.
 */
public final class SimDisk implements StorageDisk {

    /** A file's content: shared by every name the file has, live or durable. */
    private static final class Inode {
        byte[] data = new byte[0];
        int length;
        int synced;

        void append(ByteBuffer buffer) {
            int n = buffer.remaining();
            if (length + n > data.length) {
                data = Arrays.copyOf(data, Math.max(length + n, data.length * 2 + 64));
            }
            buffer.get(data, length, n);
            length += n;
        }
    }

    /** A change of names not yet synced. {@code inode == null} with {@code !directory}: a deletion. */
    private record Op(Path dir, Kind kind, Path path, Path target, Inode inode) {}

    private enum Kind {
        PUT,
        DELETE,
        MKDIR,
        MOVE
    }

    private final Map<Path, Inode> live = new HashMap<>();
    private final Set<Path> liveDirs = new HashSet<>();
    private final Map<Path, Inode> durable = new HashMap<>();
    private final Set<Path> durableDirs = new HashSet<>();
    private final List<Op> pending = new ArrayList<>();
    private final Set<Path> locks = new HashSet<>();
    private long changes;
    private long failAt = Long.MAX_VALUE;
    private long forces;
    private boolean failNextForce;
    private Runnable onForce;

    public SimDisk() {
        Path root = key(Path.of("/"));
        liveDirs.add(root);
        durableDirs.add(root);
    }

    /** The same key for operations on a drive-relative Windows path and its absolute form. */
    private static Path key(Path path) {
        return path.toAbsolutePath().normalize();
    }

    /** The {@code n}-th change from now (append, force, create, rename, delete, directory sync) fails, and every later one. */
    public synchronized void failAfter(long n) {
        failAt = changes + n;
    }

    /**
     * The next file sync fails, without making anything durable, and the disk works again after
     * it: what a disk that reports a write-back error does once.
     */
    public synchronized void failNextForce() {
        failNextForce = true;
    }

    /** Runs {@code action} at the start of each file sync, without the lock of this disk; {@code null}: nothing. */
    public synchronized void onForce(Runnable action) {
        onForce = action;
    }

    /** Changes made so far: what {@link #failAfter} counts. */
    public synchronized long changes() {
        return changes;
    }

    /** File syncs made so far. */
    public synchronized long forces() {
        return forces;
    }

    /** Whether a change failed because of {@link #failAfter}. */
    public synchronized boolean failed() {
        return changes >= failAt;
    }

    /**
     * Cuts the power: what was not synced survives in part, chosen by {@code random}; the disk
     * then works again ({@link #failAfter} is reset) and every lock is released.
     */
    public synchronized void powerLoss(RandomGenerator random) {
        int kept = pending.isEmpty() ? 0 : random.nextInt(pending.size() + 1);
        for (Op op : pending.subList(0, kept)) {
            applyDurable(op);
        }
        pending.clear();
        // Names whose directory is not durable are gone with it.
        durable.keySet().removeIf(p -> !durableDirs.contains(p.getParent()));
        durableDirs.removeIf(d -> d.getParent() != null && !durableDirs.contains(d.getParent()));
        live.clear();
        live.putAll(durable);
        liveDirs.clear();
        liveDirs.addAll(durableDirs);
        Set<Inode> inodes = new HashSet<>(durable.values());
        for (Inode inode : inodes) {
            int unsynced = inode.length - inode.synced;
            inode.length = inode.synced + (unsynced == 0 ? 0 : random.nextInt(unsynced + 1));
            inode.synced = inode.length;
        }
        locks.clear();
        failAt = Long.MAX_VALUE;
    }

    /** Flips one bit of {@code file}, as a failing disk would. */
    public synchronized void flipBit(Path file, long offset) {
        Inode inode = live.get(key(file));
        inode.data[(int) offset] ^= 1;
    }

    /** Cuts {@code file} to {@code length} bytes, durably. */
    public synchronized void truncate(Path file, int length) {
        Inode inode = live.get(key(file));
        inode.length = Math.min(inode.length, length);
        inode.synced = Math.min(inode.synced, inode.length);
    }

    /** The changes made, described, when {@link #trace} is on. */
    public final List<String> trace = new ArrayList<>();

    public boolean tracing;

    private void change(String what) throws IOException {
        if (tracing) {
            trace.add(changes + (changes >= failAt ? " FAILS " : " ") + what);
        }
        if (changes++ >= failAt) {
            throw new IOException("simulated crash: the disk is gone");
        }
    }

    private void applyDurable(Op op) {
        switch (op.kind()) {
            case PUT -> durable.put(op.path(), op.inode());
            case DELETE -> {
                durable.remove(op.path());
                durableDirs.remove(op.path());
            }
            case MKDIR -> durableDirs.add(op.path());
            case MOVE -> rename(durable, durableDirs, op.path(), op.target());
        }
    }

    private static void rename(Map<Path, Inode> files, Set<Path> dirs, Path source, Path target) {
        if (files.containsKey(source)) {
            files.put(target, files.remove(source));
            return;
        }
        if (!dirs.contains(source)) {
            return;
        }
        Map<Path, Inode> moved = new HashMap<>();
        files.keySet().removeIf(p -> {
            if (p.startsWith(source)) {
                moved.put(target.resolve(source.relativize(p)), files.get(p));
                return true;
            }
            return false;
        });
        Set<Path> movedDirs = new HashSet<>();
        dirs.removeIf(d -> {
            if (d.startsWith(source)) {
                movedDirs.add(target.resolve(source.relativize(d)));
                return true;
            }
            return false;
        });
        files.putAll(moved);
        dirs.addAll(movedDirs);
    }

    @Override
    public synchronized void createDirectories(Path dir) throws IOException {
        Path d = key(dir);
        List<Path> missing = new ArrayList<>();
        for (Path p = d; p != null && !liveDirs.contains(p); p = p.getParent()) {
            missing.addFirst(p);
        }
        for (Path p : missing) {
            change("createDirectories " + p);
            liveDirs.add(p);
            pending.add(new Op(p.getParent(), Kind.MKDIR, p, null, null));
        }
    }

    @Override
    public synchronized List<Path> list(Path dir) {
        Path parent = key(dir);
        List<Path> entries = new ArrayList<>();
        for (Path p : live.keySet()) {
            if (parent.equals(p.getParent())) entries.add(dir.resolve(p.getFileName()));
        }
        for (Path p : liveDirs) {
            if (parent.equals(p.getParent())) entries.add(dir.resolve(p.getFileName()));
        }
        entries.sort(null);
        return entries;
    }

    @Override
    public synchronized boolean exists(Path path) {
        Path entry = key(path);
        return live.containsKey(entry) || liveDirs.contains(entry);
    }

    @Override
    public synchronized boolean isDirectory(Path path) {
        return liveDirs.contains(key(path));
    }

    @Override
    public synchronized AppendFile create(Path file) throws IOException {
        file = key(file);
        parent(file);
        change("create " + file);
        Inode inode = new Inode();
        live.put(file, inode);
        pending.add(new Op(file.getParent(), Kind.PUT, file, null, inode));
        return new Handle(inode, file);
    }

    @Override
    public synchronized AppendFile append(Path file) throws IOException {
        Inode inode = live.get(key(file));
        if (inode == null) throw new NoSuchFileException(file.toString());
        return new Handle(inode, file);
    }

    @Override
    public synchronized InputStream read(Path file) throws IOException {
        Inode inode = live.get(key(file));
        if (inode == null) throw new NoSuchFileException(file.toString());
        return new ByteArrayInputStream(Arrays.copyOf(inode.data, inode.length));
    }

    @Override
    public synchronized long size(Path file) {
        Inode inode = live.get(key(file));
        return inode == null ? 0 : inode.length;
    }

    @Override
    public synchronized void move(Path from, Path to) throws IOException {
        Path source = key(from);
        Path target = key(to);
        if (!live.containsKey(source) && !liveDirs.contains(source)) {
            throw new NoSuchFileException(source.toString());
        }
        parent(target);
        change("move " + source + " -> " + target);
        if (liveDirs.contains(source)) {
            // changes not yet synced inside a directory belong to it, whatever its name becomes
            pending.replaceAll(op -> new Op(
                    moved(op.dir(), source, target),
                    op.kind(),
                    moved(op.path(), source, target),
                    op.target() == null ? null : moved(op.target(), source, target),
                    op.inode()));
        }
        rename(live, liveDirs, source, target);
        pending.add(new Op(source.getParent(), Kind.MOVE, source, target, null));
    }

    private static Path moved(Path path, Path source, Path target) {
        return path.startsWith(source) ? target.resolve(source.relativize(path)) : path;
    }

    @Override
    public synchronized void delete(Path path) throws IOException {
        path = key(path);
        if (!live.containsKey(path) && !liveDirs.contains(path)) {
            return;
        }
        change("delete " + path);
        live.remove(path);
        liveDirs.remove(path);
        pending.add(new Op(path.getParent(), Kind.DELETE, path, null, null));
    }

    @Override
    public synchronized void syncDirectory(Path dir) throws IOException {
        dir = key(dir);
        change("syncDirectory " + dir);
        List<Op> kept = new ArrayList<>();
        for (Op op : pending) {
            if (dir.equals(op.dir())) {
                applyDurable(op);
            } else {
                kept.add(op);
            }
        }
        pending.clear();
        pending.addAll(kept);
    }

    @Override
    public synchronized AutoCloseable lock(Path path) throws IOException {
        Path file = key(path);
        if (!locks.add(file)) {
            throw new IOException(file + " is locked");
        }
        return () -> {
            synchronized (SimDisk.this) {
                locks.remove(file);
            }
        };
    }

    private void parent(Path file) throws IOException {
        if (!liveDirs.contains(file.getParent())) {
            throw new FileNotFoundException("no directory " + file.getParent());
        }
    }

    /** An open file; appends go to its inode, whatever its names. */
    private final class Handle implements AppendFile {
        private final Inode inode;
        private final Path path;
        private boolean closed;

        Handle(Inode inode, Path path) {
            this.inode = inode;
            this.path = path;
        }

        @Override
        public void append(ByteBuffer... buffers) throws IOException {
            synchronized (SimDisk.this) {
                open();
                change("append " + path + " at " + inode.length);
                for (ByteBuffer b : buffers) {
                    inode.append(b);
                }
            }
        }

        @Override
        public void force() throws IOException {
            Runnable started;
            int covered;
            synchronized (SimDisk.this) {
                open();
                started = onForce;
                covered = inode.length;
            }
            if (started != null) started.run();
            synchronized (SimDisk.this) {
                open();
                change("force " + path + " " + inode.length);
                if (failNextForce) {
                    failNextForce = false;
                    throw new IOException("write-back failed (simulated)");
                }
                forces++;
                inode.synced = Math.max(inode.synced, started == null ? inode.length : covered);
            }
        }

        @Override
        public long size() {
            synchronized (SimDisk.this) {
                return inode.length;
            }
        }

        @Override
        public void close() {
            synchronized (SimDisk.this) {
                closed = true;
            }
        }

        private void open() throws IOException {
            if (closed) throw new java.nio.channels.ClosedChannelException();
        }
    }
}
