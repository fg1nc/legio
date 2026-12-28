package io.fginc.legio.internal.store;

import io.fginc.legio.sim.SimDisk;
import io.fginc.legio.spi.MapJournal;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.PersistenceProvider;
import io.fginc.legio.testing.PartitionStoreContract;
import java.nio.file.Path;

/** The journal of the persistent maps under the contract, on a simulated disk, every map persistent. */
class DurablePartitionStoreContractTest extends PartitionStoreContract {

    @Override
    protected PartitionStore create(int partitions) throws Exception {
        MapJournal store = PersistenceProvider.load()
                .openJournal(
                        new InMemoryPartitionStore(partitions),
                        new SimDisk(),
                        new MapJournal.Settings(Path.of("/data/maps"), MapJournal.Sync.ALWAYS, 1 << 20),
                        partitions,
                        map -> true,
                        Runnable::run,
                        () -> 1_000L);
        store.recover();
        return store;
    }
}
