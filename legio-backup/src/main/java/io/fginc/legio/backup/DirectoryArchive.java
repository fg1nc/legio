package io.fginc.legio.backup;

import io.fginc.legio.BackupInfo;
import io.fginc.legio.RestoreMode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.MapArchive;
import io.fginc.legio.spi.StoredEntry;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/// Directory archives of persistent maps. All partitions are verified before any is applied.
public final class DirectoryArchive implements MapArchive {
    private static final System.Logger LOG = System.getLogger(DirectoryArchive.class.getName());
    /** Copies pulled, or partitions sent, at once. */
    private static final int WINDOW = 16;

    @Override
    public void prepare(Path dir) throws IOException {
        BackupFiles.prepare(dir);
    }

    @Override
    public BackupInfo restore(Path dir, RestoreMode mode, Target target) throws IOException {
        int partitionCount = target.count();
        BackupFiles.Manifest manifest;
        try {
            manifest = BackupFiles.readManifest(dir);
        } catch (NoSuchFileException e) {
            throw new IllegalStateException("No finished backup in " + dir, e);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read the backup in " + dir + ": " + e.getMessage(), e);
        }
        if (manifest.partitions() != partitionCount) {
            throw new IllegalStateException("The backup in " + dir + " comes from a cluster of " + manifest.partitions()
                    + " partitions, this one has " + partitionCount);
        }
        if (mode == RestoreMode.REQUIRE_PERSISTENCE) {
            for (String map : manifest.maps()) {
                if (target.requiresOptIn().test(map)) {
                    throw new IllegalStateException("Cannot restore " + dir + ": map '" + map
                            + "' is not persistent here. Configure persistence for it or explicitly use "
                            + "RestoreMode.ALLOW_VOLATILE_MAPS to import it in memory only");
                }
            }
        }
        return send(dir, manifest, target);
    }

    @Override
    public BackupInfo backup(Path dir, Source source) throws IOException {
        int partitionCount = source.count();
        Duration timeout = source.timeout();
        long started = System.nanoTime();
        long createdAt = source.createdAt();
        TreeSet<String> maps = new TreeSet<>();
        long entries = 0;
        long bytes = 0;
        Deque<CompletableFuture<List<StoredEntry>>> pending = new ArrayDeque<>();
        int next = 0;
        for (int p = 0; p < partitionCount; p++) {
            while (next < partitionCount && pending.size() < WINDOW) {
                pending.add(source.copy().apply(next++));
            }
            List<StoredEntry> copy = await(pending.removeFirst(), p, "copy", timeout);
            for (StoredEntry e : copy) {
                maps.add(e.map());
            }
            entries += copy.size();
            bytes += BackupFiles.writePartition(dir, p, createdAt, copy);
        }
        BackupFiles.syncPartitions(dir, partitionCount);
        source.checkPassive().run(); // the copies were taken while no write was taken: the backup is a consistent cut
        BackupFiles.Manifest manifest =
                new BackupFiles.Manifest(partitionCount, createdAt, List.copyOf(maps), entries, bytes);
        BackupFiles.writeManifest(dir, manifest);
        BackupInfo info = info(dir, manifest, started);
        LOG.log(
                System.Logger.Level.INFO,
                "Backed up " + entries + " entr(ies) of " + maps.size() + " persistent map(s) into " + dir + " ("
                        + bytes / 1024 + " KiB) in " + info.took().toMillis() + " ms");
        return info;
    }

    private BackupInfo send(Path dir, BackupFiles.Manifest manifest, Target target) throws IOException {
        int partitionCount = target.count();
        Duration timeout = target.timeout();
        long started = System.nanoTime();
        BackupFiles.verify(dir, manifest);
        Deque<CompletableFuture<Void>> pending = new ArrayDeque<>();
        int confirmed = 0;
        int attempted = 0;
        try {
            for (int p = 0; p < partitionCount; p++) {
                List<StoredEntry> entries = BackupFiles.readPartition(dir, p, manifest.createdAt());
                attempted++;
                pending.add(target.merge().apply(p, entries));
                if (pending.size() == WINDOW) {
                    await(pending.removeFirst(), confirmed, "restore", timeout);
                    confirmed++;
                }
            }
            while (!pending.isEmpty()) {
                await(pending.removeFirst(), confirmed, "restore", timeout);
                confirmed++;
            }
        } catch (IOException | RuntimeException e) {
            // A hand-off can already be visible even when its acknowledgement has not arrived.
            String done = confirmed == 0 ? "none" : "0.." + (confirmed - 1);
            String uncertain = confirmed == attempted ? "none" : confirmed + ".." + (attempted - 1);
            throw new LegioException(
                    "Restore from " + dir + " failed. Confirmed partitions: " + done + ". Possibly applied partitions: "
                            + uncertain + ". " + e.getMessage(),
                    e);
        }
        BackupInfo info = info(dir, manifest, started);
        LOG.log(
                System.Logger.Level.INFO,
                "Restored " + manifest.entries() + " entr(ies) of "
                        + manifest.maps().size()
                        + " map(s) from " + dir + " (taken " + info.createdAt() + ") in "
                        + info.took().toMillis() + " ms");
        return info;
    }

    private <T> T await(CompletableFuture<T> future, int partition, String what, Duration timeout) {
        try {
            return future.get(timeout.toMillis() * 2, TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            throw new LegioException(
                    "The " + what + " of partition " + partition + " failed: " + cause.getMessage(), cause);
        } catch (TimeoutException e) {
            throw new LegioException("The " + what + " of partition " + partition + " timed out", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted during the " + what + " of partition " + partition, e);
        }
    }

    private static BackupInfo info(Path dir, BackupFiles.Manifest manifest, long started) {
        return new BackupInfo(
                dir.toString(),
                Instant.ofEpochMilli(manifest.createdAt()),
                manifest.partitions(),
                manifest.maps(),
                manifest.entries(),
                manifest.bytes(),
                Duration.ofNanos(System.nanoTime() - started));
    }
}
