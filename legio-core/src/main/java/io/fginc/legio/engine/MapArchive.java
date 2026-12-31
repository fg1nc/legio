package io.fginc.legio.engine;

import io.fginc.legio.BackupInfo;
import io.fginc.legio.RestoreMode;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.StoredEntry;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiFunction;
import java.util.function.IntFunction;
import java.util.function.Predicate;

/// Optional archive provider. Partition access is valid only during the call.
public interface MapArchive {
    /// Optional validator for one internal catalogue map. Only that map's entries
    /// are decoded; application data stay opaque to the backup process.
    interface Catalog {
        /// Exact reserved map name.
        String map();

        /// Validate a definition. Return its required backing map, or null for a
        /// removal marker or a declaration that does not own its storage.
        String backingMap(StoredEntry entry, Serializer serializer) throws IOException;
    }

    /// Bind the member's codec and storage policy to this operation when validating catalogues.
    default MapArchive forMember(Serializer serializer, Predicate<String> persistent) {
        return this;
    }

    /// Check the destination before the member suspends writes.
    void prepare(Path directory) throws IOException;

    /// Read merged copies while the cluster is passive. Check the hold before publication.
    record Source(
            int count,
            long createdAt,
            Duration timeout,
            IntFunction<CompletableFuture<List<StoredEntry>>> copy,
            Runnable checkPassive) {}

    BackupInfo backup(Path directory, Source source) throws IOException;

    /// The member selects the current replicas and only merges newer versions.
    /// A map needs opt-in if restoring it would leave it in memory only.
    record Target(
            int count,
            Duration timeout,
            Predicate<String> requiresOptIn,
            BiFunction<Integer, List<StoredEntry>, CompletableFuture<Void>> merge) {}

    /// Verify the entire archive and the persistence policy before the first merge.
    BackupInfo restore(Path directory, RestoreMode mode, Target target) throws IOException;
}
