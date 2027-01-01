package io.fginc.legio;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;

/**
 * The state of the cluster as one node sees it: members, partition placement, redundancy, transfers
 * in progress and maps. {@link #toString()} renders an aligned table when legio-reports is installed.
 *
 * <p>{@link LegioNode#info()} gives the local view at once: the member list and partition table of this
 * node, and the storage of this node only. {@link LegioNode#clusterInfo()} also asks every data member
 * for its storage and transfers. In both, a member whose storage is unknown has an empty
 * {@link MemberInfo#storage()}, {@link #complete()} is false if it is alive or suspected, and
 * {@link #maps()} count only the members whose storage is known. Dead and departed members are
 * listed until they are forgotten, with no partition and no storage.
 *
 * @param clusterName      {@link LegioConfig#clusterName()}
 * @param version          Legio version of the reporting node; {@code dev} when run from classes
 * @param partitionCount   number of partitions
 * @param backupCount      backup copies of each partition, on top of the primary
 * @param localMember      the reporting node
 * @param complete         true when the storage of every alive or suspected member is known
 * @param members          every member the reporting node knows, in its view order
 * @param redundancy       whether every partition and every file block has all its copies
 * @param partitionsAtRisk partitions with fewer complete copies than {@code backupCount + 1}; 0 unless
 *                         {@link Redundancy#AT_RISK}
 * @param migrations       partition copies still in transfer, known on the members whose storage is known
 * @param maps             maps with at least one stored entry or removal marker, by name
 * @param partitions       every partition, by id
 * @param reservedMembers absent UUIDs with reserved placement
 * @param quorums          the maps given a {@link MapConfig#minClusterSize()} in the reporting node's
 *                         configuration, by name or pattern, and whether it sees enough data members for them
 * @param placement        how the copies follow the members' {@link Topology}; {@link PlacementInfo#NONE}
 *                         when no member declares one
 * @param blocksAtRisk     blocks of file trees with fewer copies than
 *                         {@code backupCount + 1}, at least: counted every two seconds by the primary of each
 *                         partition, on the members whose storage is known. A copy that misses blocks only
 *                         is still complete in {@code partitionsAtRisk}
 */
public record ClusterInfo(
        String clusterName,
        String version,
        int partitionCount,
        int backupCount,
        Member localMember,
        boolean complete,
        List<MemberInfo> members,
        Redundancy redundancy,
        int partitionsAtRisk,
        List<MigrationInfo> migrations,
        List<MapInfo> maps,
        List<PartitionInfo> partitions,
        List<String> reservedMembers,
        List<QuorumInfo> quorums,
        PlacementInfo placement,
        long blocksAtRisk) {

    /// A cluster without topology.
    ///
    /// @param clusterName [LegioConfig#clusterName()]
    /// @param version Legio version of the reporting node; `dev` when run from classes
    /// @param partitionCount number of partitions
    /// @param backupCount backup copies of each partition, on top of the primary
    /// @param localMember the reporting node
    /// @param complete true when the storage of every alive or suspected member is known
    /// @param members every member the reporting node knows, in its view order
    /// @param redundancy whether every partition and every file block has all its copies
    /// @param partitionsAtRisk partitions with fewer complete copies than `backupCount + 1`; 0 unless
    ///     [Redundancy#AT_RISK]
    /// @param migrations partition copies still in transfer, known on the members whose storage is known
    /// @param maps maps with at least one stored entry or removal marker, by name
    /// @param partitions every partition, by id
    /// @param reservedMembers absent UUIDs with reserved placement
    /// @param quorums the maps given a [MapConfig#minClusterSize()] in the reporting node's configuration,
    ///     by name or pattern, and whether it sees enough data members for them
    public ClusterInfo(
            String clusterName,
            String version,
            int partitionCount,
            int backupCount,
            Member localMember,
            boolean complete,
            List<MemberInfo> members,
            Redundancy redundancy,
            int partitionsAtRisk,
            List<MigrationInfo> migrations,
            List<MapInfo> maps,
            List<PartitionInfo> partitions,
            List<String> reservedMembers,
            List<QuorumInfo> quorums) {
        this(
                clusterName,
                version,
                partitionCount,
                backupCount,
                localMember,
                complete,
                members,
                redundancy,
                partitionsAtRisk,
                migrations,
                maps,
                partitions,
                reservedMembers,
                quorums,
                PlacementInfo.NONE,
                0);
    }

    /// Creates a cluster view without reserved members, quorum reports or placement diagnostics.
    ///
    /// @param clusterName [LegioConfig#clusterName()]
    /// @param version Legio version of the reporting node; `dev` when run from classes
    /// @param partitionCount number of partitions
    /// @param backupCount backup copies of each partition, on top of the primary
    /// @param localMember the reporting node
    /// @param complete true when the storage of every alive or suspected member is known
    /// @param members every member the reporting node knows, in its view order
    /// @param redundancy whether every partition and every file block has all its copies
    /// @param partitionsAtRisk partitions with fewer complete copies than `backupCount + 1`; 0 unless
    ///     [Redundancy#AT_RISK]
    /// @param migrations partition copies still in transfer, known on the members whose storage is known
    /// @param maps maps with at least one stored entry or removal marker, by name
    /// @param partitions every partition, by id
    public ClusterInfo(
            String clusterName,
            String version,
            int partitionCount,
            int backupCount,
            Member localMember,
            boolean complete,
            List<MemberInfo> members,
            Redundancy redundancy,
            int partitionsAtRisk,
            List<MigrationInfo> migrations,
            List<MapInfo> maps,
            List<PartitionInfo> partitions) {
        this(
                clusterName,
                version,
                partitionCount,
                backupCount,
                localMember,
                complete,
                members,
                redundancy,
                partitionsAtRisk,
                migrations,
                maps,
                partitions,
                List.of(),
                List.of(),
                PlacementInfo.NONE,
                0);
    }

    /// Captures the reporting member's view, copying the membership, partition and policy lists.
    ///
    /// @param clusterName [LegioConfig#clusterName()]
    /// @param version Legio version of the reporting node; `dev` when run from classes
    /// @param partitionCount number of partitions
    /// @param backupCount backup copies of each partition, on top of the primary
    /// @param localMember the reporting node
    /// @param complete true when the storage of every alive or suspected member is known
    /// @param members every member the reporting node knows, in its view order
    /// @param redundancy whether every partition and every file block has all its copies
    /// @param partitionsAtRisk partitions with fewer complete copies than `backupCount + 1`; 0 unless
    ///     [Redundancy#AT_RISK]
    /// @param migrations partition copies still in transfer, known on the members whose storage is known
    /// @param maps maps with at least one stored entry or removal marker, by name
    /// @param partitions every partition, by id
    /// @param reservedMembers absent UUIDs with reserved placement
    /// @param quorums the maps given a [MapConfig#minClusterSize()] in the reporting node's configuration,
    ///     by name or pattern, and whether it sees enough data members for them
    /// @param placement how the copies follow the members' [Topology]; [PlacementInfo#NONE] when no member
    ///     declares one
    /// @param blocksAtRisk blocks of file trees with fewer copies than `backupCount + 1`,
    ///     at least: counted every two seconds by the primary of each partition, on the members whose
    ///     storage is known. A copy that misses blocks only is still complete in `partitionsAtRisk`
    public ClusterInfo {
        reservedMembers = List.copyOf(reservedMembers);
        quorums = List.copyOf(quorums);
        Objects.requireNonNull(clusterName, "clusterName");
        Objects.requireNonNull(version, "version");
        Objects.requireNonNull(localMember, "localMember");
        Objects.requireNonNull(redundancy, "redundancy");
        Objects.requireNonNull(placement, "placement");
        members = List.copyOf(members);
        migrations = List.copyOf(migrations);
        maps = List.copyOf(maps);
        partitions = List.copyOf(partitions);
    }

    /// {@return the members that hold partitions: every member but the lite ones}
    public List<MemberInfo> dataMembers() {
        return members.stream().filter(m -> !m.member().lite()).toList();
    }

    /// Optional member diagnostics. Supplied by legio-reports.
    public interface Renderer {
        /// Higher priorities win. The built-in renderer has priority -1 so custom renderers
        /// take precedence by default. Ties keep the first provider discovered by [ServiceLoader].
        default int priority() {
            return 0;
        }

        /// Formats a snapshot as an aligned table.
        String cluster(ClusterInfo snapshot);

        /// Formats the startup banner. An empty color override selects terminal detection.
        String banner(String cluster, Member self, String version, Optional<Instant> built, Optional<Boolean> color);

        /// Discovers the renderer once on the member's class or module path.
        static Optional<Renderer> find() {
            return Holder.RENDERER;
        }
    }

    private static final class Holder {
        static final Optional<Renderer> RENDERER =
                selectRenderer(ServiceLoader.load(Renderer.class, ClusterInfo.class.getClassLoader()));
    }

    static Optional<Renderer> selectRenderer(Iterable<Renderer> renderers) {
        Renderer best = null;
        for (Renderer renderer : renderers) {
            if (best == null || renderer.priority() > best.priority()) best = renderer;
        }
        return Optional.ofNullable(best);
    }

    /// Aligned report with legio-reports, otherwise a short identifier for diagnostics.
    @Override
    public String toString() {
        return Renderer.find().map(r -> r.cluster(this)).orElseGet(() -> "ClusterInfo[" + clusterName + "]");
    }
}
