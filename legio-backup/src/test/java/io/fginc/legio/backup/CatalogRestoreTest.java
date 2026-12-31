package io.fginc.legio.backup;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.RestoreMode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.MapArchive;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CatalogRestoreTest {
    private static final String CATALOG = "__legio.test.catalog";
    private static final String DATA = "prices";
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final MapArchive.Catalog DEFINITIONS = new MapArchive.Catalog() {
        @Override
        public String map() {
            return CATALOG;
        }

        @Override
        public String backingMap(StoredEntry entry, Serializer serializer) throws IOException {
            if (entry.value().value()[0] != 1) throw new IOException("Corrupt definition");
            return DATA;
        }
    };
    private final DirectoryArchive archive = new DirectoryArchive(Map.of(CATALOG, DEFINITIONS), null, map -> true);

    @TempDir
    Path dir;

    private static StoredEntry entry(String map, int value) {
        return new StoredEntry(map, new byte[] {1}, new Versioned(new byte[] {(byte) value}, 1, "source"));
    }

    private void write(List<StoredEntry> last, List<String> catalogs) throws IOException {
        long bytes = BackupFiles.writePartition(dir, 0, 42, List.of(entry(DATA, 1)));
        bytes += BackupFiles.writePartition(dir, 1, 42, last);
        BackupFiles.writeManifest(
                dir, new BackupFiles.Manifest(2, 42, List.of(CATALOG, DATA), 1 + last.size(), bytes, catalogs));
    }

    @Test
    void noDefinitionIsPublishedIfADataAcknowledgementFails() throws Exception {
        write(List.of(entry(CATALOG, 1), entry(DATA, 2)), List.of(CATALOG));
        var applied = new ArrayList<String>();
        var target = new MapArchive.Target(2, TIMEOUT, map -> false, (p, entries) -> {
            entries.forEach(e -> applied.add(e.map()));
            return p == 1
                    ? CompletableFuture.failedFuture(new IOException("Lost acknowledgement"))
                    : CompletableFuture.completedFuture(null);
        });
        assertThrows(LegioException.class, () -> archive.restore(dir, RestoreMode.REQUIRE_PERSISTENCE, target));
        assertEquals(List.of(DATA, DATA), applied);
    }

    @Test
    void unreadableDefinitionsAndMissingProvidersStopRestoreBeforeAnyMerge() throws Exception {
        write(List.of(entry(CATALOG, 99)), List.of(CATALOG));
        var target = new MapArchive.Target(
                2, TIMEOUT, map -> false, (p, entries) -> fail("Preflight failed to protect the data"));
        assertThrows(IOException.class, () -> archive.restore(dir, RestoreMode.REQUIRE_PERSISTENCE, target));
        assertThrows(
                IllegalStateException.class,
                () -> new DirectoryArchive().restore(dir, RestoreMode.REQUIRE_PERSISTENCE, target));
    }

    @Test
    void legacyDefinitionWithoutItsBackingMapFailsBeforePublication() throws Exception {
        long bytes = BackupFiles.writePartition(dir, 0, 42, List.of(entry(CATALOG, 1)));
        BackupFiles.writeManifest(dir, new BackupFiles.Manifest(1, 42, List.of(CATALOG), 1, bytes));
        var target = new MapArchive.Target(
                1, TIMEOUT, map -> false, (p, entries) -> fail("An empty table was inferred from missing data"));
        assertThrows(IOException.class, () -> archive.restore(dir, RestoreMode.REQUIRE_PERSISTENCE, target));
    }

    @Test
    void legacyManifestWithRowsCanStillBeRead() throws Exception {
        write(List.of(entry(CATALOG, 1)), List.of());
        var applied = new ArrayList<String>();
        var target = new MapArchive.Target(2, TIMEOUT, map -> false, (p, entries) -> {
            entries.forEach(e -> applied.add(e.map()));
            return CompletableFuture.completedFuture(null);
        });
        archive.restore(dir, RestoreMode.REQUIRE_PERSISTENCE, target);
        assertEquals(List.of(DATA, CATALOG), applied);
    }
}
