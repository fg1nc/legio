package io.fginc.legio;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * A backup of the persistent maps, as {@link LegioNode#backupMaps} wrote it or {@link LegioNode#restoreMaps}
 * read it.
 *
 * @param directory  where its files are
 * @param createdAt  when it was taken: it holds every write acknowledged before
 * @param partitions partition count of the cluster it comes from
 * @param maps       the maps it holds entries of, sorted
 * @param entries    entries it holds, removal markers included
 * @param bytes      size of its files
 * @param took       time the backup or the restore took
 */
public record BackupInfo(
        String directory,
        Instant createdAt,
        int partitions,
        List<String> maps,
        long entries,
        long bytes,
        Duration took) {

    public io.fginc.legio.api.Administration.Backup report(String name) {
        return new io.fginc.legio.api.Administration.Backup(
                name, createdAt, partitions, maps, entries, bytes, took, directory);
    }

    public static String defaultName(Instant at) {
        return "backup-"
                + java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'")
                        .withZone(java.time.ZoneOffset.UTC)
                        .format(at);
    }

    /// Captures metadata for a backup, including its creation time and the maps it contains.
    ///
    /// @param directory where its files are
    /// @param createdAt when it was taken: it holds every write acknowledged before
    /// @param partitions partition count of the cluster it comes from
    /// @param maps the maps it holds entries of, sorted
    /// @param entries entries it holds, removal markers included
    /// @param bytes size of its files
    /// @param took time the backup or the restore took
    public BackupInfo {
        Objects.requireNonNull(directory, "directory");
        Objects.requireNonNull(createdAt, "createdAt");
        maps = List.copyOf(maps);
        Objects.requireNonNull(took, "took");
    }
}
