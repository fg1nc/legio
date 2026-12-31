package io.fginc.legio.backup;

import io.fginc.legio.BackupInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.RestoreMode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.MapArchive;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.StoredEntry;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.BitSet;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;

/// Directory archives of persistent maps. All partitions are verified before any is applied.
public final class DirectoryArchive implements MapArchive {
    private static final System.Logger LOG = System.getLogger(DirectoryArchive.class.getName());
    /** Copies pulled, or partitions sent, at once. */
    private static final int WINDOW = 16;

    private final Map<String, Catalog> catalogs;
    private final Serializer serializer;
    private final Predicate<String> persistent;

    public DirectoryArchive() {
        this(Map.of(), null, name -> false);
    }

    DirectoryArchive(Map<String, Catalog> catalogs, Serializer serializer, Predicate<String> persistent) {
        this.catalogs = catalogs;
        this.serializer = serializer;
        this.persistent = persistent;
    }

    @Override
    public MapArchive forMember(Serializer serializer, Predicate<String> persistent) {
        var providers = new HashMap<String, Catalog>();
        for (var catalog : ServiceLoader.load(Catalog.class, DirectoryArchive.class.getClassLoader())) {
            String map = catalog.map();
            if (!map.startsWith(LegioConfig.RESERVED_MAP_PREFIX) || providers.putIfAbsent(map, catalog) != null) {
                throw new IllegalStateException("Expected a distinct internal catalogue map");
            }
        }
        return new DirectoryArchive(Map.copyOf(providers), serializer, persistent);
    }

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
        if (!catalogs.keySet().containsAll(manifest.catalogs())) {
            throw new IllegalStateException("Missing catalogue provider for " + manifest.catalogs());
        }
        return send(dir, manifest, target, mode);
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
                var catalog = catalogs.get(e.map());
                if (catalog != null) {
                    String backing = catalog.backingMap(e, serializer);
                    if (backing != null && !persistent.test(backing)) {
                        throw new IllegalStateException(
                                "Cannot archive a managed table without its rows: configure persistence for "
                                        + backing);
                    }
                }
            }
            entries += copy.size();
            bytes += BackupFiles.writePartition(dir, p, createdAt, copy);
        }
        BackupFiles.syncPartitions(dir, partitionCount);
        source.checkPassive().run(); // the copies were taken while no write was taken: the backup is a consistent cut
        BackupFiles.Manifest manifest = new BackupFiles.Manifest(
                partitionCount,
                createdAt,
                List.copyOf(maps),
                entries,
                bytes,
                maps.stream().filter(catalogs::containsKey).toList());
        BackupFiles.writeManifest(dir, manifest);
        BackupInfo info = info(dir, manifest, started);
        LOG.log(
                System.Logger.Level.INFO,
                "Backed up " + entries + " entr(ies) of " + maps.size() + " persistent map(s) into " + dir + " ("
                        + bytes / 1024 + " KiB) in " + info.took().toMillis() + " ms");
        return info;
    }

    private BackupInfo send(Path dir, BackupFiles.Manifest manifest, Target target, RestoreMode mode)
            throws IOException {
        int partitionCount = target.count();
        Duration timeout = target.timeout();
        long started = System.nanoTime();
        BitSet definitions = new BitSet();
        BackupFiles.verify(dir, manifest, (partition, entry) -> {
            var catalog = catalogs.get(entry.map());
            if (catalog == null) return;
            definitions.set(partition);
            String backing = catalog.backingMap(entry, serializer);
            if (backing == null) return;
            // Old backups did not distinguish an empty managed table from an omitted volatile one.
            if (!manifest.catalogs().contains(entry.map()) && !manifest.maps().contains(backing)) {
                throw new IOException("Backup lacks a verified backing map for " + backing);
            }
            if (target.requiresOptIn().test(backing)
                    && (mode == RestoreMode.REQUIRE_PERSISTENCE || persistent.test(entry.map()))) {
                throw new IllegalStateException("Cannot restore a managed table without persistent rows: " + backing);
            }
        });
        Deque<CompletableFuture<Void>> pending = new ArrayDeque<>();
        int confirmed = 0;
        int attempted = 0;
        try {
            for (int p = 0; p < partitionCount; p++) {
                List<StoredEntry> entries = BackupFiles.readPartition(dir, p, manifest.createdAt());
                if (definitions.get(p)) entries.removeIf(e -> catalogs.containsKey(e.map()));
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
        // Publish definitions only after every replica acknowledged its rows.
        // Re-read just the catalogue partitions, keeping memory bounded by a single partition.
        for (int p = definitions.nextSetBit(0); p >= 0; p = definitions.nextSetBit(p + 1)) {
            try {
                var entries = BackupFiles.readPartition(dir, p, manifest.createdAt());
                entries.removeIf(e -> !catalogs.containsKey(e.map()));
                await(target.merge().apply(p, entries), p, "catalogue restore", timeout);
            } catch (IOException | RuntimeException failure) {
                throw new LegioException(
                        "All data partitions confirmed. Catalogue restore may be partial at partition " + p
                                + ". Retry with the same backup",
                        failure);
            }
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
