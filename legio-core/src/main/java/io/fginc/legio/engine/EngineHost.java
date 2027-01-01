package io.fginc.legio.engine;

import io.fginc.legio.Member;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.MemberService;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.ServiceScheduler;
import java.util.List;
import java.util.Set;
import java.util.function.LongSupplier;

/// Per-member facilities for an explicitly selected engine. Views expose eligible workers
/// separately from the membership used to track callers and process restarts.
public record EngineHost(
        Settings config,
        Clock clock,
        ServiceScheduler scheduler,
        Membership membership,
        PartitionService partitions,
        LocalPartitions data,
        Maps maps,
        java.util.Optional<Registry> registry,
        Serializer format,
        ServiceDirectory directory,
        int maxItemBytes,
        LongSupplier random) {

    /// Settings for this service. No keys, transport factories or store references.
    ///
    /// @param persistenceGap why this member could lose an acknowledged write to a map when the whole
    ///     cluster stops, or empty when its settings keep it: a data member writing to disk before it
    ///     answers, with a backup, and without expiry, eviction, encryption or an external store
    public record Settings(
            int taskConcurrency,
            java.time.Duration operationTimeout,
            java.time.Duration callTimeout,
            java.time.Duration probeInterval,
            io.fginc.legio.LegioConfig.Options options,
            java.util.function.Predicate<String> encrypted,
            java.util.function.Function<String, java.util.Optional<String>> persistenceGap) {}

    /// A locally bound engine, made available only to its declared dependents.
    public interface Engine {}

    /// Binding allocates no resources. Start and close follow the MemberService lifecycle.
    public interface Provider extends MemberService {
        Engine bind(EngineHost host, List<Engine> dependencies);

        default void viewChanged() {}

        default void memberRestarted(Member member) {}
    }

    /// Private linearizable storage for this service, available with fixed CP voters.
    /// Expected null means absent, a null value erases the record. The active index changes in the very
    /// same decision.
    public interface Registry {
        byte[] read(String key);

        boolean compareAndSet(String key, byte[] expected, byte[] value, boolean active);

        List<String> keys(boolean activeOnly);
    }

    public interface Membership {
        Member self();

        ClusterView view();

        /// Eligible workers of this service with all required local services and connectors.
        List<Member> workers(Set<Capability> requirements);

        /// Checks this process directly, without trusting a possibly stale advertisement.
        boolean supports(Set<Capability> requirements);

        long generation(String uuid);

        boolean joined();

        boolean inMaintenance();
    }

    public record ClusterView(List<Member> members, Set<String> maintenance, List<Member> workers) {
        public boolean contains(String uuid) {
            return members.stream().anyMatch(m -> m.uuid().equals(uuid));
        }
    }

    public interface PartitionService {
        Member primary(int partition);

        int partitionOf(byte[] key);

        int partitionCount();

        boolean isPrimary(int partition);

        void awaitReady(int partition);
    }

    public record KeyValue(byte[] key, byte[] value) {}

    public interface LocalPartitions {
        /// Streams one partition. A changed owner invalidates the entire scan.
        boolean scan(String map, int partition, java.util.function.Consumer<List<KeyValue>> page);

        /// Returns null if the primary changed while reading. Remote reads use bounded pages.
        List<KeyValue> entries(String map, int partition);

        /// As [#entries(String, int)], for the live entries of `keys` only, stored keys of this partition.
        List<KeyValue> entries(String map, int partition, List<byte[]> keys);

        /// Gives the version of every stored entry, removal markers included, when this member is the
        /// primary of the partition. Returns false otherwise.
        boolean versions(
                String map, int partition, java.util.function.Consumer<io.fginc.legio.spi.EntryVersion> visitor);
    }
    /// Only the reserved maps of the current service. Keys and values are opaque.
    public interface Maps {
        byte[] get(String map, byte[] key);

        boolean putIfAbsent(String map, byte[] key, byte[] value);

        boolean replace(String map, byte[] key, byte[] expected, byte[] value);

        boolean remove(String map, byte[] key, byte[] expected);

        void delete(String map, byte[] key);

        void deleteAll(String map, List<byte[]> keys);

        void set(String map, byte[] key, byte[] value, boolean quorum);

        List<KeyValue> entries(String map);

        /// Cluster-wide keys without transferring the values.
        List<byte[]> keys(String map);

        List<byte[]> localKeys(String map);
    }
}
