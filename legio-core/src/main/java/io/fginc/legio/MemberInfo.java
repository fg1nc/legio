package io.fginc.legio;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * One member as the reporting node sees it.
 *
 * @param member      the member; {@link Member#lite()} tells its role
 * @param local       true for the node that produced the report
 * @param state       membership state, as the reporting node sees it
 * @param generation  the member's current process: its start time in milliseconds. A member keeps its
 *                    identity across restarts; each restart raises its generation
 * @param incarnation the member's incarnation within its generation: raised by the member itself to
 *                    refute a suspicion
 * @param primaries   partitions this member is primary for
 * @param backups     partitions this member holds a backup copy of
 * @param storage     what the member stores; empty when unknown: another member in {@link LegioNode#info()},
 *                    or a member that did not answer in time in {@link LegioNode#clusterInfo()}
 * @param attributes  what the member publishes about itself with {@link LegioNode#setMemberAttribute},
 *                    sorted by key; empty when it publishes nothing. Gossiped with the membership,
 *                    so a change reaches this node within a few probe periods. Reserved
 *                    attributes ({@code legio.topology}) are left out
 * @param topology    where the member runs, as it declares it ({@link LegioConfig#topology()});
 *                    {@link Topology#NONE} when it declares nothing
 */
public record MemberInfo(
        Member member,
        boolean local,
        State state,
        long generation,
        long incarnation,
        int primaries,
        int backups,
        Optional<Storage> storage,
        Map<String, String> attributes,
        Topology topology) {

    /** Membership state of a member, from best to worst. */
    public enum State {
        /** Answers its probes. */
        ALIVE,
        /** Missed its probes; keeps its partitions until it is declared dead or refutes the suspicion. */
        SUSPECT,
        /** Declared dead; its partitions moved to the other members. */
        DEAD,
        /** Left gracefully after handing its partitions over. */
        LEFT
    }

    /**
     * What a member stores, removed keys excluded. Bytes count the serialized keys and values.
     *
     * @param entries       entries of the partitions it is primary for
     * @param bytes         size of those entries
     * @param backupEntries entries of its backup copies
     * @param backupBytes   size of its backup copies
     * @param blocks        blocks of file trees it keeps, primary and backup
     *                      copies together, already counted in the four figures above: what its
     *                      block store holds, on disk with {@code LEGIO_FILES_STORE=disk}, in its
     *                      heap otherwise. A block shared by several files counts once
     *                     ; a retired copy not deleted yet still counts
     * @param blockBytes    size of those blocks, counted like the figures above: data plus key
     *                      (about 70 bytes); on disk each block file also has a header of about a
     *                      hundred bytes
     * @param offHeap       the native memory of its off-heap maps ({@link MapConfig#storage()}),
     *                      primary and backup copies together, already counted in the figures above
     *                      by their serialized size; {@link OffHeap#NONE} when it keeps no map off-heap
     */
    public record Storage(
            long entries,
            long bytes,
            long backupEntries,
            long backupBytes,
            long blocks,
            long blockBytes,
            OffHeap offHeap) {

        /** What a member without data stores, a lite member for instance. */
        public static final Storage EMPTY = new Storage(0, 0, 0, 0, 0, 0);

        /// Records the member's storage usage, including its off-heap allocation.
        ///
        /// @param entries entries of the partitions it is primary for
        /// @param bytes size of those entries
        /// @param backupEntries entries of its backup copies
        /// @param backupBytes size of its backup copies
        /// @param blocks blocks of file trees it keeps, primary and backup copies
        ///     together, already counted in the four figures above: what its block store holds, on disk
        ///     with `LEGIO_FILES_STORE=disk`, in its heap otherwise. A block shared by several files
        ///     counts once; a retired copy not deleted yet still counts
        /// @param blockBytes size of those blocks, counted like the figures above: data plus key (about 70
        ///     bytes); on disk each block file also has a header of about a hundred bytes
        /// @param offHeap the native memory of its off-heap maps ([MapConfig#storage()]), primary and
        ///     backup copies together, already counted in the figures above by their serialized size;
        ///     [OffHeap#NONE] when it keeps no map off-heap
        public Storage {
            Objects.requireNonNull(offHeap, "offHeap");
        }

        /// A member that keeps no map off-heap.
        ///
        /// @param entries entries of the partitions it is primary for
        /// @param bytes size of those entries
        /// @param backupEntries entries of its backup copies
        /// @param backupBytes size of its backup copies
        /// @param blocks blocks of file trees it keeps, primary and backup copies
        ///     together, already counted in the four figures above: what its block store holds, on disk
        ///     with `LEGIO_FILES_STORE=disk`, in its heap otherwise. A block shared by several files
        ///     counts once; a retired copy not deleted yet still counts
        /// @param blockBytes size of those blocks, counted like the figures above: data plus key (about 70
        ///     bytes); on disk each block file also has a header of about a hundred bytes
        public Storage(long entries, long bytes, long backupEntries, long backupBytes, long blocks, long blockBytes) {
            this(entries, bytes, backupEntries, backupBytes, blocks, blockBytes, OffHeap.NONE);
        }
    }

    /**
     * The native memory a member holds for its off-heap maps ({@code legio-offheap}).
     *
     * @param usedBytes     bytes the entries take: their records and hash indexes
     * @param reservedBytes bytes held, used or not: blocks of native memory partly filled included.
     *                      What the process takes beside its heap for these maps
     * @param maxBytes      the member's limit ({@link LegioConfig.Builder#offHeapMaxBytes});
     *                      {@link Long#MAX_VALUE} for none, {@code 0} when it keeps no map off-heap
     */
    public record OffHeap(long usedBytes, long reservedBytes, long maxBytes) {

        /** A member that keeps no map off-heap. */
        public static final OffHeap NONE = new OffHeap(0, 0, 0);

        /// {@return whether the member keeps maps off-heap}
        public boolean present() {
            return maxBytes > 0;
        }
    }

    /// A member that declares no topology.
    ///
    /// @param member the member; [Member#lite()] tells its role
    /// @param local true for the node that produced the report
    /// @param state membership state, as the reporting node sees it
    /// @param generation the member's current process: its start time in milliseconds. A member keeps its
    ///     identity across restarts; each restart raises its generation
    /// @param incarnation the member's incarnation within its generation: raised by the member itself to
    ///     refute a suspicion
    /// @param primaries partitions this member is primary for
    /// @param backups partitions this member holds a backup copy of
    /// @param storage what the member stores; empty when unknown: another member in [LegioNode#info()], or a
    ///     member that did not answer in time in [LegioNode#clusterInfo()]
    /// @param attributes what the member publishes about itself with [LegioNode#setMemberAttribute], sorted
    ///     by key; empty when it publishes nothing. Gossiped with the membership, so a change reaches this
    ///     node within a few probe periods. Reserved attributes (`legio.topology`) are left out
    public MemberInfo(
            Member member,
            boolean local,
            State state,
            long generation,
            long incarnation,
            int primaries,
            int backups,
            Optional<Storage> storage,
            Map<String, String> attributes) {
        this(member, local, state, generation, incarnation, primaries, backups, storage, attributes, Topology.NONE);
    }

    /// Captures a member's identity, placement and health at the time of the report.
    ///
    /// @param member the member; [Member#lite()] tells its role
    /// @param local true for the node that produced the report
    /// @param state membership state, as the reporting node sees it
    /// @param generation the member's current process: its start time in milliseconds. A member keeps its
    ///     identity across restarts; each restart raises its generation
    /// @param incarnation the member's incarnation within its generation: raised by the member itself to
    ///     refute a suspicion
    /// @param primaries partitions this member is primary for
    /// @param backups partitions this member holds a backup copy of
    /// @param storage what the member stores; empty when unknown: another member in [LegioNode#info()], or a
    ///     member that did not answer in time in [LegioNode#clusterInfo()]
    /// @param attributes what the member publishes about itself with [LegioNode#setMemberAttribute], sorted
    ///     by key; empty when it publishes nothing. Gossiped with the membership, so a change reaches this
    ///     node within a few probe periods. Reserved attributes (`legio.topology`) are left out
    /// @param topology where the member runs, as it declares it ([LegioConfig#topology()]);
    ///     [Topology#NONE] when it declares nothing
    public MemberInfo {
        Objects.requireNonNull(member, "member");
        Objects.requireNonNull(topology, "topology");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(storage, "storage");
        attributes = Collections.unmodifiableMap(new TreeMap<>(attributes));
    }
}
