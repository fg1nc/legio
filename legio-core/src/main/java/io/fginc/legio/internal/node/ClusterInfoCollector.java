package io.fginc.legio.internal.node;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.MapInfo;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.MigrationInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.QuorumInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.Topology;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.cluster.TopologyAttribute;
import io.fginc.legio.internal.data.DataMessages.MapStorage;
import io.fginc.legio.internal.data.DataMessages.StorageReport;
import io.fginc.legio.internal.data.Quorums;
import io.fginc.legio.internal.data.StorageStats;
import io.fginc.legio.internal.partition.CopyStatus;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.partition.PartitionTable;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;

/**
 * Builds the {@link ClusterInfo} reports from what the layers know: the members and their states
 * (cluster), the partition table and transfers (partition), and the storage figures (data).
 */
final class ClusterInfoCollector {

    /** A member with its membership state, generation, incarnation and attributes, as this node sees it. */
    record MemberStatus(
            Member member,
            MemberInfo.State state,
            long generation,
            long incarnation,
            Map<String, String> attributes,
            Topology topology) {

        MemberStatus(Member member, MemberInfo.State state, long generation, long incarnation) {
            this(member, state, generation, incarnation, Map.of(), Topology.NONE);
        }
    }

    private final String clusterName;
    private final int backupCount;
    private final Membership membership;
    private final PartitionService partitions;
    private final StorageStats storage;
    private final Quorums quorums;

    ClusterInfoCollector(
            String clusterName,
            int backupCount,
            Membership membership,
            PartitionService partitions,
            StorageStats storage,
            Quorums quorums) {
        this.clusterName = clusterName;
        this.quorums = quorums;
        this.backupCount = backupCount;
        this.membership = membership;
        this.partitions = partitions;
        this.storage = storage;
    }

    /** The local view: no network, only this node's storage is known. */
    ClusterInfo local() {
        PartitionTable table = partitions.table();
        List<MemberStatus> members = statuses();
        Member self = membership.self();
        return assemble(
                clusterName,
                BuildInfo.version(),
                backupCount,
                self,
                members,
                table,
                Map.of(self.uuid(), storage.local()),
                Set.of(),
                quorums.info());
    }

    /**
     * Asks every data member for its storage; a member that does not answer within the call timeout
     * is reported with an unknown storage and its copies are not counted as complete.
     */
    CompletableFuture<ClusterInfo> cluster() {
        PartitionTable table = partitions.table();
        List<MemberStatus> members = statuses();
        Member self = membership.self();
        Map<String, StorageReport> reports = new HashMap<>();
        Set<String> silent = new HashSet<>();
        List<CompletableFuture<Void>> asked = new ArrayList<>();
        for (MemberStatus status : members) {
            Member m = status.member();
            if (m.lite() || !countedInView(status.state())) {
                continue;
            }
            asked.add(storage.of(m).handle((report, error) -> {
                synchronized (reports) {
                    if (error == null) {
                        reports.put(m.uuid(), report);
                    } else {
                        silent.add(m.uuid());
                    }
                }
                return null;
            }));
        }
        List<QuorumInfo> quorumInfos = quorums.info();
        return CompletableFuture.allOf(asked.toArray(CompletableFuture[]::new)).thenApply(done -> {
            synchronized (reports) {
                return assemble(
                        clusterName,
                        BuildInfo.version(),
                        backupCount,
                        self,
                        members,
                        table,
                        reports,
                        silent,
                        quorumInfos);
            }
        });
    }

    /** The members and their states, from this node's member list. */
    private List<MemberStatus> statuses() {
        return statuses(membership.records());
    }

    /**
     * The single place that maps the membership states to the reported ones. Every record is listed,
     * dead and departed members included (they own no partition until they are forgotten), in the
     * order of the view: by host, port, then uuid.
     */
    static List<MemberStatus> statuses(List<MemberRecord> records) {
        return records.stream()
                .sorted(Comparator.comparing((MemberRecord r) -> r.member().host())
                        .thenComparingInt(r -> r.member().port())
                        .thenComparing(MemberRecord::uuid))
                .map(r -> new MemberStatus(
                        r.member(),
                        state(r.state()),
                        r.generation(),
                        r.incarnation(),
                        TopologyAttribute.visible(r.attributes()),
                        TopologyAttribute.of(r).orElse(Topology.NONE)))
                .toList();
    }

    private static MemberInfo.State state(MemberState state) {
        return switch (state) {
            case ALIVE -> MemberInfo.State.ALIVE;
            case SUSPECT -> MemberInfo.State.SUSPECT;
            case DEAD -> MemberInfo.State.DEAD;
            case LEFT -> MemberInfo.State.LEFT;
        };
    }

    /**
     * The report, computed without network.
     *
     * @param members in display order; the members of {@code table} must be among them
     * @param reports storage of the members whose storage is known, by uuid; a lite member's is known to be empty
     * @param silent  members asked that did not answer: their copies do not count as complete
     * @param quorumInfos the protected maps' quorums, as this node sees them
     */
    static ClusterInfo assemble(
            String clusterName,
            String version,
            int backupCount,
            Member self,
            List<MemberStatus> members,
            PartitionTable table,
            Map<String, StorageReport> reports,
            Set<String> silent,
            List<QuorumInfo> quorumInfos) {
        int partitionCount = table.partitionCount();
        Map<String, MemberStatus> byUuid = new HashMap<>();
        members.forEach(s -> byUuid.put(s.member().uuid(), s));
        Map<String, int[]> owned = new HashMap<>();
        List<PartitionInfo> partitionInfos = new ArrayList<>(partitionCount);
        List<MigrationInfo> migrations = new ArrayList<>();
        Map<String, Map<Integer, CopyStatus>> copies = new HashMap<>();
        reports.forEach((uuid, r) -> {
            Map<Integer, CopyStatus> byPartition = new HashMap<>();
            r.copies().forEach(c -> byPartition.put(c.partition(), c));
            copies.put(uuid, byPartition);
        });

        int atRisk = 0;
        for (int p = 0; p < partitionCount; p++) {
            List<Member> replicas = table.replicas(p);
            Map<Member, ReplicaState> states = new LinkedHashMap<>();
            long epoch = 0;
            int complete = 0;
            for (int i = 0; i < replicas.size(); i++) {
                Member m = replicas.get(i);
                owned.computeIfAbsent(m.uuid(), u -> new int[2])[i == 0 ? 0 : 1]++;
                Map<Integer, CopyStatus> reported = copies.get(m.uuid());
                CopyStatus copy = reported == null ? null : reported.get(p);
                if (copy != null) {
                    states.put(m, copy.state());
                    epoch = Math.max(epoch, copy.epoch());
                }
                if (copy != null && copy.state() == ReplicaState.SYNCING) {
                    migrations.add(new MigrationInfo(p, m));
                }
                // A copy counts once known active; another member's copy in the local view is unknown and counts.
                boolean active = reported == null || copy != null && copy.state() == ReplicaState.ACTIVE;
                MemberStatus status = byUuid.get(m.uuid());
                boolean alive = status != null && status.state() == MemberInfo.State.ALIVE;
                if (alive && active && !silent.contains(m.uuid())) {
                    complete++;
                }
            }
            for (MemberStatus s : members) {
                Map<Integer, CopyStatus> reported = copies.get(s.member().uuid());
                CopyStatus copy = reported == null ? null : reported.get(p);
                if (copy != null && copy.state() == ReplicaState.LEAVING) {
                    states.put(s.member(), ReplicaState.LEAVING);
                    epoch = Math.max(epoch, copy.epoch());
                }
            }
            Member primary = table.primary(p);
            StorageReport reporter = primary == null ? null : reports.get(primary.uuid());
            PartitionInfo.Load load = reporter != null && states.get(primary) == ReplicaState.ACTIVE
                    ? reporter.loads().get(p)
                    : null;
            partitionInfos.add(new PartitionInfo(p, replicas, epoch, states, Optional.ofNullable(load)));
            if (complete < backupCount + 1) {
                atRisk++;
            }
        }

        boolean noData = members.stream().noneMatch(s -> !s.member().lite() && countedInView(s.state()));
        long blocksAtRisk =
                reports.values().stream().mapToLong(StorageReport::blocksAtRisk).sum();
        Redundancy redundancy = noData
                ? Redundancy.NO_DATA_MEMBER
                : atRisk > 0 || blocksAtRisk > 0 ? Redundancy.AT_RISK : Redundancy.SAFE;

        List<MemberInfo> memberInfos = new ArrayList<>(members.size());
        boolean complete = true;
        Map<String, long[]> maps = new TreeMap<>();
        for (MemberStatus s : members) {
            Member m = s.member();
            int[] counts = owned.getOrDefault(m.uuid(), new int[2]);
            StorageReport report = reports.get(m.uuid());
            Optional<MemberInfo.Storage> stored;
            if (report != null) {
                long[] sum = new long[6];
                for (MapStorage ms : report.maps()) {
                    sum[0] += ms.entries();
                    sum[1] += ms.bytes();
                    sum[2] += ms.backupEntries();
                    sum[3] += ms.backupBytes();
                    if (EngineBinaryMaps.isBlockMap(ms.map())) {
                        sum[4] += ms.entries() + ms.backupEntries();
                        sum[5] += ms.bytes() + ms.backupBytes();
                    }
                    long[] total = maps.computeIfAbsent(ms.map(), n -> new long[2]);
                    total[0] += ms.entries();
                    total[1] += ms.bytes();
                }
                stored = Optional.of(
                        new MemberInfo.Storage(sum[0], sum[1], sum[2], sum[3], sum[4], sum[5], report.offHeap()));
            } else if (m.lite()) {
                stored = Optional.of(MemberInfo.Storage.EMPTY);
            } else {
                stored = Optional.empty();
                complete &= !countedInView(s.state());
            }
            memberInfos.add(new MemberInfo(
                    m,
                    m.uuid().equals(self.uuid()),
                    s.state(),
                    s.generation(),
                    s.incarnation(),
                    counts[0],
                    counts[1],
                    stored,
                    s.attributes(),
                    s.topology()));
        }
        List<MapInfo> mapInfos = new ArrayList<>(maps.size());
        maps.forEach((name, t) -> mapInfos.add(new MapInfo(name, t[0], t[1])));

        return new ClusterInfo(
                clusterName,
                version,
                partitionCount,
                backupCount,
                self,
                complete,
                memberInfos,
                redundancy,
                noData ? 0 : atRisk,
                migrations,
                mapInfos,
                partitionInfos,
                table.reserved(),
                quorumInfos,
                table.placement(),
                noData ? 0 : blocksAtRisk);
    }

    private static boolean countedInView(MemberInfo.State state) {
        return state == MemberInfo.State.ALIVE || state == MemberInfo.State.SUSPECT;
    }
}
