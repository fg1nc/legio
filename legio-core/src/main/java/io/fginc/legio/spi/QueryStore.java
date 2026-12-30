package io.fginc.legio.spi;

import java.util.Collection;
import java.util.List;
import java.util.Map;

/// Optional secondary indexes on top of a partition store. Every write including migration,
/// repair and expiry goes through this same store under the partition lock.
/// @param <I> the member's index type
public interface QueryStore<I> extends PartitionStore {
    /// Creates a per-member decorator. Both planning and index updates use the same instance.
    interface Provider<I> {
        QueryStore<I> open(
                PartitionStore store,
                int partitions,
                java.util.function.Function<String, Map<String, I>> indexes,
                Serializer serializer);
    }

    /// Reads attributes before locking. Run the returned cleanup even for a rejected write.
    Runnable prepareWrite(int partition, String map, byte[] key, byte[] value);

    Map<String, I> definitions(String map);

    void change(String map, String path, I type);

    void invalidate(int partition, String map);

    /// Called once per tick. The member runs the supplied work under the partition lock.
    void maintain(Partitions partitions);

    interface Partitions {
        int count();

        boolean primary(int partition);
        /// Recheck ownership under lock and skip work if the role changed or a primary is not ready.
        int locked(int partition, boolean primary, java.util.function.IntSupplier work);
    }

    /// The member decodes the request with its own class filter before planning: a query of the same
    /// provider, or an [io.fginc.legio.EntryPredicate] alone, of which only the candidates are asked.
    Plan plan(String map, Object request);

    interface Plan {
        /// Under the partition lock. A null result requests a scan.
        Collection<byte[]> candidates(int partition);

        /// Outside the lock, after the member checked ownership, versions and expiry.
        List<byte[]> run(List<? extends Entry> entries) throws Exception;
    }

    interface Entry {
        byte[] key();

        byte[] value();
    }
}
