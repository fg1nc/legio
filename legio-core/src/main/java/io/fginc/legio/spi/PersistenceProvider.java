package io.fginc.legio.spi;

import java.io.IOException;
import java.nio.file.Path;
import java.util.function.Consumer;
import java.util.function.Predicate;

/** Optional local data persistence, selected only for persistent maps or disk file blocks. */
public interface PersistenceProvider {
    /** Resolve exactly one provider. A disk request must never silently become volatile. */
    static PersistenceProvider load() {
        return Providers.require(PersistenceProvider.class, "legio-persistence");
    }

    /**
     * Lock the configured directory and wrap the member's store. The member supplies
     * the persistence policy, snapshot executor and clock, and calls {@link MapJournal#recover}
     * before any writes.
     */
    MapJournal openJournal(
            PartitionStore entries,
            StorageDisk disk,
            MapJournal.Settings settings,
            int partitionCount,
            Predicate<String> persistent,
            Consumer<Runnable> background,
            java.util.function.LongSupplier millis)
            throws IOException;

    /** Lock the directory and open the local file blocks. */
    Blocks openBlocks(Path directory, long maxBytes, boolean sync) throws IOException;

    /** File blocks with a heartbeat for the member's restart policy. */
    interface Blocks extends BlockStore {
        /** Locked storage directory. */
        Path directory();
        /** Last recorded heartbeat, or zero when absent. */
        long lastAlive();
        /** Record a heartbeat for the next restart. */
        void markAlive(long millis);
    }
}
