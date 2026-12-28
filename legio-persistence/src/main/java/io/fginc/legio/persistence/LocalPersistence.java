package io.fginc.legio.persistence;

import io.fginc.legio.spi.MapJournal;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.PersistenceProvider;
import io.fginc.legio.spi.StorageDisk;
import java.io.IOException;
import java.nio.file.Path;
import java.util.function.Consumer;
import java.util.function.Predicate;

/** Local disk formats for persistent maps and file blocks. */
public final class LocalPersistence implements PersistenceProvider {
    @Override
    public MapJournal openJournal(
            PartitionStore entries,
            StorageDisk disk,
            MapJournal.Settings settings,
            int partitionCount,
            Predicate<String> persistent,
            Consumer<Runnable> background,
            java.util.function.LongSupplier millis)
            throws IOException {
        return DurablePartitionStore.open(entries, disk, settings, partitionCount, persistent, background, millis);
    }

    @Override
    public Blocks openBlocks(Path directory, long maxBytes, boolean sync) throws IOException {
        return DiskBlockStore.open(directory, maxBytes, sync);
    }
}
