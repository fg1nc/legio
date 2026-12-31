package io.fginc.legio.backup;

import io.fginc.legio.spi.PrivateFiles;
import io.fginc.legio.spi.StoredEntry;
import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * The files of a backup of the persistent maps: one file per partition, {@code partition-<n>}, then
 * the {@value #MANIFEST} that describes them, written last. A directory without the manifest is a
 * backup that did not finish.
 *
 * <p>A partition file has the header and the records of a version 1 snapshot: its
 * entries, then an end record with their count; its header carries the partition and the backup's
 * creation time, which the manifest repeats. Every file is synced ({@link #syncPartitions}) before the manifest is written.
 */
public final class BackupFiles {

    /** Name of the manifest, the last file a backup writes. */
    public static final String MANIFEST = "legio-backup.properties";

    static final int BACKUP_MAGIC = 0x4C47424B; // "LGBK"
    private static final int FORMAT = 2;
    private static final String PREFIX = "partition-";
    private static final int CHUNK = 1 << 20;

    private BackupFiles() {}

    /**
     * What a backup holds.
     *
     * @param partitions partition count of the cluster it comes from
     * @param createdAt  when it was taken, in milliseconds since the epoch
     * @param maps       the maps it holds entries of, sorted
     * @param entries    entries over all partitions, removal markers included
     * @param bytes      size of the partition files
     * @param catalogs   catalogues whose backing maps were verified persistent, even when empty
     */
    public record Manifest(
            int partitions, long createdAt, List<String> maps, long entries, long bytes, List<String> catalogs) {
        public Manifest(int partitions, long createdAt, List<String> maps, long entries, long bytes) {
            this(partitions, createdAt, maps, entries, bytes, List.of());
        }

        public Manifest {
            maps = List.copyOf(maps);
            catalogs = List.copyOf(catalogs);
        }
    }

    /**
     * Creates the directory of a new backup; refuses one that already holds files, so that a
     * backup never mixes with another.
     */
    public static void prepare(Path dir) throws IOException {
        PrivateFiles.createDirectories(dir);
        try (Stream<Path> files = Files.list(dir)) {
            if (files.findAny().isPresent()) {
                throw new FileAlreadyExistsException(
                        dir.toString(), null, "not empty: a backup goes to a new directory");
            }
        }
    }

    /** Writes and syncs the file of one partition; returns its size in bytes. */
    public static long writePartition(Path dir, int partition, long createdAt, List<StoredEntry> entries)
            throws IOException {
        Path file = dir.resolve(PREFIX + partition);
        long size = 0;
        try (FileChannel out = PrivateFiles.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            ByteBuffer chunk = ByteBuffer.allocate(CHUNK);
            chunk.put(ArchiveRecords.header(partition, createdAt));
            for (StoredEntry e : entries) {
                ByteBuffer record = ArchiveRecords.entry(e);
                if (record.remaining() > chunk.remaining()) {
                    size += drain(out, chunk);
                    if (record.remaining() > chunk.capacity()) {
                        size += writeFully(out, record);
                        continue;
                    }
                }
                chunk.put(record);
            }
            ByteBuffer end = ArchiveRecords.end(entries.size());
            if (end.remaining() > chunk.remaining()) {
                size += drain(out, chunk);
            }
            chunk.put(end);
            size += drain(out, chunk);
        }
        return size;
    }

    /** Checks the whole backup before applying anything, retaining only one partition at a time. */
    public static void verify(Path dir, Manifest manifest) throws IOException {
        verify(dir, manifest, (partition, entry) -> {});
    }

    @FunctionalInterface
    interface Check {
        void accept(int partition, StoredEntry entry) throws IOException;
    }

    static void verify(Path dir, Manifest manifest, Check check) throws IOException {
        TreeSet<String> maps = new TreeSet<>();
        long entries = 0;
        long bytes = 0;
        for (int p = 0; p < manifest.partitions(); p++) {
            List<StoredEntry> partition = readPartition(dir, p, manifest.createdAt());
            for (StoredEntry entry : partition) {
                maps.add(entry.map());
                check.accept(p, entry);
            }
            entries += partition.size();
            bytes += Files.size(dir.resolve(PREFIX + p));
        }
        if (entries != manifest.entries()
                || bytes != manifest.bytes()
                || !List.copyOf(maps).equals(manifest.maps())) {
            throw new IOException(
                    dir.resolve(MANIFEST) + " does not match the maps, entries or size of the partitions");
        }
    }

    /** Syncs the partition files written by {@link #writePartition}, several at once. */
    public static void syncPartitions(Path dir, int partitions) throws IOException {
        List<java.util.concurrent.Future<Void>> syncs = new ArrayList<>();
        try (var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            java.util.concurrent.Semaphore permits = new java.util.concurrent.Semaphore(32);
            for (int p = 0; p < partitions; p++) {
                Path file = dir.resolve(PREFIX + p);
                syncs.add(executor.submit(() -> {
                    permits.acquire();
                    try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
                        channel.force(true);
                    } finally {
                        permits.release();
                    }
                    return null;
                }));
            }
            for (var sync : syncs) {
                sync.get();
            }
        } catch (java.util.concurrent.ExecutionException e) {
            throw e.getCause() instanceof IOException io ? io : new IOException(e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new java.io.InterruptedIOException("interrupted while syncing " + dir);
        }
    }

    private static long drain(FileChannel out, ByteBuffer chunk) throws IOException {
        chunk.flip();
        long written = writeFully(out, chunk);
        chunk.clear();
        return written;
    }

    private static long writeFully(FileChannel out, ByteBuffer buffer) throws IOException {
        long written = 0;
        while (buffer.hasRemaining()) {
            written += out.write(buffer);
        }
        return written;
    }

    /** Writes the manifest, synced and renamed into place, then syncs the directory: the backup is complete. */
    public static void writeManifest(Path dir, Manifest manifest) throws IOException {
        Properties properties = new Properties();
        properties.setProperty("partitions", Integer.toString(manifest.partitions()));
        properties.setProperty("createdAt", Long.toString(manifest.createdAt()));
        properties.setProperty("entries", Long.toString(manifest.entries()));
        properties.setProperty("bytes", Long.toString(manifest.bytes()));
        // Keep version 1 whenever its comma-separated map list is unambiguous.
        if (manifest.maps().stream().noneMatch(name -> name.isEmpty() || name.contains(","))) {
            properties.setProperty("format", "1");
            properties.setProperty("maps", String.join(",", manifest.maps()));
        } else {
            properties.setProperty("format", Integer.toString(FORMAT));
            properties.setProperty("mapCount", Integer.toString(manifest.maps().size()));
            for (int i = 0; i < manifest.maps().size(); i++) {
                properties.setProperty("map." + i, manifest.maps().get(i));
            }
        }
        // An optional v1/v2 property, absent from pre-catalogue archives.
        for (int i = 0; i < manifest.catalogs().size(); i++) {
            properties.setProperty("catalog." + i, manifest.catalogs().get(i));
        }
        StringWriter text = new StringWriter();
        properties.store(text, null);
        Path temp = dir.resolve(MANIFEST + ".tmp");
        try (FileChannel out = PrivateFiles.open(
                temp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            writeFully(out, ByteBuffer.wrap(text.toString().getBytes(StandardCharsets.UTF_8)));
            out.force(true);
        }
        Files.move(temp, dir.resolve(MANIFEST), StandardCopyOption.ATOMIC_MOVE);
        try (FileChannel directory = FileChannel.open(dir, StandardOpenOption.READ)) {
            directory.force(true);
        } catch (IOException ignored) {
            // Some systems cannot open a directory for syncing.
        }
    }

    /**
     * Reads the manifest of a backup.
     *
     * @throws NoSuchFileException when the directory holds no finished backup
     * @throws IOException         when the manifest cannot be read, or is not one this version reads
     */
    public static Manifest readManifest(Path dir) throws IOException {
        Path file = dir.resolve(MANIFEST);
        Properties p = new Properties();
        try {
            p.load(new StringReader(Files.readString(file, StandardCharsets.UTF_8)));
            int format = Integer.parseInt(p.getProperty("format", ""));
            List<String> maps = new ArrayList<>();
            if (format == 1) {
                String names = p.getProperty("maps");
                if (names == null) {
                    throw new IOException(file + ": missing maps");
                }
                if (!names.isEmpty()) {
                    maps.addAll(Arrays.asList(names.split(",")));
                }
            } else if (format == FORMAT) {
                int count = Integer.parseInt(p.getProperty("mapCount", ""));
                if (count < 0) {
                    throw new IOException(file + ": invalid map count");
                }
                for (int i = 0; i < count; i++) {
                    String name = p.getProperty("map." + i);
                    if (name == null) {
                        throw new IOException(file + ": missing map." + i);
                    }
                    maps.add(name);
                }
            } else {
                throw new IOException(file + ": unsupported backup format " + format);
            }
            List<String> catalogs = new ArrayList<>();
            while (p.containsKey("catalog." + catalogs.size())) {
                String name = p.getProperty("catalog." + catalogs.size());
                if (!maps.contains(name) || catalogs.contains(name))
                    throw new IOException(file + ": invalid catalogue list");
                catalogs.add(name);
            }
            return new Manifest(
                    Integer.parseInt(p.getProperty("partitions", "")),
                    Long.parseLong(p.getProperty("createdAt", "")),
                    maps,
                    Long.parseLong(p.getProperty("entries", "")),
                    Long.parseLong(p.getProperty("bytes", "")),
                    catalogs);
        } catch (IllegalArgumentException e) {
            throw new IOException(file + " is not a backup manifest: " + e.getMessage(), e);
        }
    }

    /**
     * Reads the entries of one partition of a backup, checking every record.
     *
     * @throws IOException when the file is missing, belongs to another backup, or fails a check
     */
    public static List<StoredEntry> readPartition(Path dir, int partition, long createdAt) throws IOException {
        Path file = dir.resolve(PREFIX + partition);
        try (InputStream raw = Files.newInputStream(file);
                DataInputStream in = new DataInputStream(new BufferedInputStream(raw, CHUNK))) {
            return ArchiveRecords.read(in, partition, createdAt);
        } catch (IOException e) {
            throw new IOException(file + ": " + e.getMessage(), e);
        }
    }
}
