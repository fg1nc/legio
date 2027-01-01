package io.fginc.legio.internal.store;

import io.fginc.legio.spi.PrivateFiles;
import io.fginc.legio.spi.StorageDisk;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.function.BiConsumer;

/**
 * The machine's file system.
 *
 * <p>Java closes a {@link FileChannel} under the thread that uses it when that thread is interrupted, as
 * cancelling a task or pausing a batch does. The journals take a failed write or sync for a failing disk, so
 * an interruption must never reach them: here it neither fails an operation nor is lost.
 */
public final class FileDisk implements StorageDisk {

    /** The file system of the machine; stateless, so one instance serves every node of a JVM. */
    public static final FileDisk INSTANCE = new FileDisk();

    /** Files synced at the same time: the disk merges their flushes, a few threads are enough. */
    private static final int PARALLEL_SYNCS = 32;

    private FileDisk() {}

    @Override
    public void forceAll(List<? extends AppendFile> files, BiConsumer<AppendFile, IOException> failed) {
        if (files.size() < 2) {
            StorageDisk.super.forceAll(files, failed);
            return;
        }
        Semaphore slots = new Semaphore(PARALLEL_SYNCS);
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (AppendFile file : files) {
                slots.acquireUninterruptibly();
                threads.execute(() -> {
                    try {
                        file.force();
                    } catch (IOException e) {
                        synchronized (failed) {
                            failed.accept(file, e);
                        }
                    } finally {
                        slots.release();
                    }
                });
            }
        }
    }

    @Override
    public void createDirectories(Path dir) throws IOException {
        PrivateFiles.createDirectories(dir);
    }

    @Override
    public List<Path> list(Path dir) throws IOException {
        if (!Files.isDirectory(dir)) {
            return List.of();
        }
        List<Path> entries = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir)) {
            stream.forEach(entries::add);
        }
        entries.sort(null);
        return entries;
    }

    @Override
    public boolean exists(Path path) {
        return Files.exists(path);
    }

    @Override
    public boolean isDirectory(Path path) {
        return Files.isDirectory(path);
    }

    @Override
    public AppendFile create(Path file) throws IOException {
        FileChannel[] opened = new FileChannel[1];
        uninterrupted(() -> opened[0] = PrivateFiles.open(
                file, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE));
        return new Channel(file, opened[0], 0);
    }

    @Override
    public AppendFile append(Path file) throws IOException {
        long length = Files.size(file);
        return new Channel(file, reopen(file, length), length);
    }

    @Override
    public InputStream read(Path file) throws IOException {
        return Files.newInputStream(file);
    }

    @Override
    public long size(Path file) throws IOException {
        try {
            return Files.size(file);
        } catch (NoSuchFileException e) {
            return 0;
        }
    }

    @Override
    public void move(Path source, Path target) throws IOException {
        Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    @Override
    public void delete(Path path) throws IOException {
        Files.deleteIfExists(path);
    }

    /** Some systems (macOS, Windows) cannot open a directory: their renames are durable without it. */
    @Override
    public void syncDirectory(Path dir) {
        try {
            uninterrupted(() -> PrivateFiles.syncDirectory(dir));
        } catch (IOException e) {
            throw new UncheckedIOException(e); // never: syncDirectory reports nothing
        }
    }

    @Override
    public AutoCloseable lock(Path file) throws IOException {
        FileChannel channel = PrivateFiles.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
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
            throw new IOException(file + " is locked by another Legio node");
        }
        return channel::close;
    }

    @Override
    public String toString() {
        return "disk";
    }

    /** The file opened for writing, cut to its first {@code length} bytes. */
    private static FileChannel reopen(Path file, long length) throws IOException {
        FileChannel[] opened = new FileChannel[1];
        uninterrupted(() -> {
            FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE);
            try {
                if (channel.size() > length) channel.truncate(length);
                channel.position(length);
            } catch (IOException e) {
                channel.close();
                throw e;
            }
            opened[0] = channel;
        });
        return opened[0];
    }

    private interface Operation {
        void run() throws IOException, InterruptedException;
    }

    /** Runs {@code operation} on a thread nobody can interrupt, and waits for its end whatever happens. */
    private static void uninterrupted(Operation operation) throws IOException {
        Throwable[] failure = new Throwable[1];
        Thread thread = Thread.startVirtualThread(() -> {
            try {
                operation.run();
            } catch (Throwable e) {
                failure[0] = e;
            }
        });
        boolean interrupted = false;
        while (true) {
            try {
                thread.join();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
        switch (failure[0]) {
            case null -> {}
            case IOException e -> throw e;
            case RuntimeException e -> throw e;
            case Error e -> throw e;
            default -> throw new IOException(failure[0]);
        }
    }

    /** An append-only view of a file channel. */
    private static final class Channel implements AppendFile {
        private final Path file;
        /** Another one after an interrupted append; the last one once closed. */
        private volatile FileChannel channel;

        private volatile boolean closed;
        private volatile long length;

        /** One sync at a time, so that each knows how the one before it ended. */
        private final Object syncing = new Object();
        /** Why a sync failed; no later one can be believed. Guarded by {@link #syncing}. */
        private IOException broken;

        Channel(Path file, FileChannel channel, long length) {
            this.file = file;
            this.channel = channel;
            this.length = length;
        }

        /**
         * On the calling thread, as handing every change over would be slow. An interruption during the write
         * leaves an unknown part of it in the file: cut that part off and write again.
         */
        @Override
        public void append(ByteBuffer... buffers) throws IOException {
            int[] starts = new int[buffers.length];
            for (int i = 0; i < buffers.length; i++) starts[i] = buffers[i].position();
            boolean interrupted = Thread.interrupted();
            try {
                while (true) {
                    try {
                        long written = 0;
                        for (ByteBuffer buffer : buffers) {
                            while (buffer.hasRemaining()) written += channel.write(buffer);
                        }
                        length += written;
                        return;
                    } catch (ClosedByInterruptException e) {
                        Thread.interrupted();
                        interrupted = true;
                        for (int i = 0; i < buffers.length; i++) buffers[i].position(starts[i]);
                        try {
                            channel = reopen(file, length);
                        } catch (IOException | RuntimeException failure) {
                            closed = true;
                            throw failure;
                        }
                    }
                }
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
        }

        @Override
        public void force() throws IOException {
            uninterrupted(() -> {
                synchronized (syncing) {
                    if (broken != null)
                        throw new IOException("An earlier sync of " + file + " failed: " + broken.getMessage(), broken);
                    while (true) {
                        FileChannel current = channel;
                        try {
                            current.force(false);
                            return;
                        } catch (ClosedChannelException e) {
                            // Closed for good, or by an append interrupted meanwhile that opens the file again.
                            while (channel == current) {
                                if (closed) throw e;
                                Thread.sleep(1);
                            }
                        } catch (IOException e) {
                            broken = e;
                            throw e;
                        }
                    }
                }
            });
        }

        @Override
        public long size() {
            return length;
        }

        @Override
        public void close() throws IOException {
            closed = true;
            channel.close();
        }
    }
}
