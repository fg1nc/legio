package io.fginc.legio;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Where one partition lives, and the state of each copy.
 *
 * @param id       partition number, from 0 to {@code partitionCount - 1}
 * @param replicas members holding a copy, primary first; empty when the cluster has no data member
 * @param epoch    highest epoch reported for the partition: it grows each time the set of replicas
 *                 changes, and the primary stamps its writes with it. 0 when no copy's state is known
 * @param copies   the copies whose state is known, by member: the replicas first, in order, then the
 *                 former holders still handing their data over ({@link ReplicaState#LEAVING}). In
 *                 {@link LegioNode#info()} only the reporting node's copy is known
 * @param load     measurements from the active primary, empty if unknown
 */
public record PartitionInfo(
        int id, List<Member> replicas, long epoch, Map<Member, ReplicaState> copies, Optional<Load> load) {

    /// Local counters on the primary. A zero value is a measurement, distinct from an absent report.
    ///
    /// @param bytes serialized live map keys and values, excluding backups and file blocks
    /// @param operations cumulative key operations evaluated on this node as primary since startup.
    ///     Batches count once per evaluated key. Compare only readings from the same primary,
    ///     member generation and partition epoch. Retries may count more than once.
    public record Load(long bytes, long operations) {}

    /// Snapshots a partition's assigned replicas and the state of its copies.
    ///
    /// @param id partition number, from 0 to `partitionCount - 1`
    /// @param replicas members holding a copy, primary first; empty when the cluster has no data member
    /// @param epoch highest epoch reported for the partition: it grows each time the set of replicas
    ///     changes, and the primary stamps its writes with it. 0 when no copy's state is known
    /// @param copies the copies whose state is known, by member: the replicas first, in order, then the
    ///     former holders still handing their data over ([ReplicaState#LEAVING]). In [LegioNode#info()] only
    ///     the reporting node's copy is known
    /// @param load measurements from the active primary, empty if unknown
    public PartitionInfo {
        Objects.requireNonNull(load, "load");
        replicas = List.copyOf(replicas);
        copies = Collections.unmodifiableMap(new LinkedHashMap<>(copies));
    }

    /// A partition without measurements.
    ///
    /// @param id partition number
    /// @param replicas assigned members, primary first
    /// @param epoch highest reported epoch
    /// @param copies known states by member
    public PartitionInfo(int id, List<Member> replicas, long epoch, Map<Member, ReplicaState> copies) {
        this(id, replicas, epoch, copies, Optional.empty());
    }

    /// A partition whose copies' states are unknown.
    ///
    /// @param id partition number, from 0 to `partitionCount - 1`
    /// @param replicas members holding a copy, primary first; empty when the cluster has no data member
    public PartitionInfo(int id, List<Member> replicas) {
        this(id, replicas, 0, Map.of());
    }

    /// {@return the member that serves the partition; empty when the cluster has no data member}
    public Optional<Member> primary() {
        return replicas.isEmpty() ? Optional.empty() : Optional.of(replicas.getFirst());
    }

    /// {@return the members holding a backup copy}
    public List<Member> backups() {
        return replicas.isEmpty() ? List.of() : replicas.subList(1, replicas.size());
    }

    /// State of `member`'s copy, when known.
    ///
    /// @param member member expected to hold a copy of the partition
    /// @return the observed state of the copy, or empty when unknown
    public Optional<ReplicaState> state(Member member) {
        return Optional.ofNullable(copies.get(member));
    }

    /// Former holders still handing their copy over.
    ///
    /// @return the replicas still transferring their data
    public List<Member> leaving() {
        return copies.entrySet().stream()
                .filter(e -> e.getValue() == ReplicaState.LEAVING)
                .map(Map.Entry::getKey)
                .toList();
    }
}
