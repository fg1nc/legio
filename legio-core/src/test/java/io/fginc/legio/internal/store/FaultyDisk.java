package io.fginc.legio.internal.store;

import io.fginc.legio.sim.SimDisk;
import io.fginc.legio.spi.StorageDisk;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

/**
 * A {@link SimDisk} whose file creations, renames and deletions fail on demand, and that counts the files it
 * creates by name prefix.
 */
final class FaultyDisk implements StorageDisk {
    final SimDisk disk = new SimDisk();
    /** Creations of the files it matches fail, as on a full disk. */
    volatile Predicate<Path> failCreate = path -> false;
    /** Renames whose source it matches fail. */
    volatile Predicate<Path> failMove = path -> false;

    /** Deletions of matching files fail. */
    volatile Predicate<Path> failDelete = path -> false;

    /** Creations refused by {@link #failCreate}. */
    final AtomicInteger refused = new AtomicInteger();

    private final java.util.Map<String, AtomicInteger> created = new java.util.concurrent.ConcurrentHashMap<>();

    /** Files created so far whose name starts with {@code prefix}. */
    int created(String prefix) {
        return created.entrySet().stream()
                .filter(e -> e.getKey().startsWith(prefix))
                .mapToInt(e -> e.getValue().get())
                .sum();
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
        if (failCreate.test(file)) {
            refused.incrementAndGet();
            throw new IOException("No space left on device");
        }
        String name = file.getFileName().toString();
        int dash = name.indexOf('-');
        created.computeIfAbsent(dash < 0 ? name : name.substring(0, dash + 1), n -> new AtomicInteger())
                .incrementAndGet();
        return disk.create(file);
    }

    @Override
    public AppendFile append(Path file) throws IOException {
        return disk.append(file);
    }

    @Override
    public InputStream read(Path file) throws IOException {
        return disk.read(file);
    }

    @Override
    public long size(Path file) throws IOException {
        return disk.size(file);
    }

    @Override
    public void move(Path source, Path target) throws IOException {
        if (failMove.test(source)) {
            throw new IOException("Cannot rename " + source);
        }
        disk.move(source, target);
    }

    @Override
    public void delete(Path path) throws IOException {
        if (failDelete.test(path)) throw new IOException("Cannot delete " + path);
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
