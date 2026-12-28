package io.fginc.legio.internal.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.MapInfo;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.MigrationInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.data.DataMessages.MapStorage;
import io.fginc.legio.internal.data.DataMessages.StorageReport;
import io.fginc.legio.internal.node.ClusterInfoCollector.MemberStatus;
import io.fginc.legio.internal.partition.CopyStatus;
import io.fginc.legio.internal.partition.PartitionTable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class ClusterInfoCollectorTest {

    private static final int PARTITIONS = 271;

    private final Member a = member("00000000-0000-4000-8000-00000000000a", 5701, false);
    private final Member b = member("00000000-0000-4000-8000-00000000000b", 5702, false);
    private final Member c = member("00000000-0000-4000-8000-00000000000c", 5703, false);
    private final Member lite = member("00000000-0000-4000-8000-0000000000ff", 5704, true);

    @Test
    void everyPartitionWithAllItsCopiesIsSafe() {
        ClusterInfo info =
                assemble(1, List.of(alive(a), alive(b), alive(c), alive(lite)), allReport(a, b, c), Set.of());

        assertEquals(Redundancy.SAFE, info.redundancy());
        assertEquals(0, info.partitionsAtRisk());
        assertTrue(info.complete());
        assertEquals(
                PARTITIONS,
                info.members().stream().mapToInt(MemberInfo::primaries).sum());
        assertEquals(
                PARTITIONS,
                info.members().stream().mapToInt(MemberInfo::backups).sum());
        MemberInfo liteInfo = info.members().get(3);
        assertEquals(0, liteInfo.primaries() + liteInfo.backups());
        assertEquals(Optional.of(MemberInfo.Storage.EMPTY), liteInfo.storage());
        assertEquals(List.of(new MapInfo("m", 30, 300)), info.maps());
        assertTrue(info.members().getFirst().local());
        assertFalse(info.members().get(1).local());
        assertEquals(PARTITIONS, info.partitions().size());
    }

    @Test
    void onlyTheActivePrimaryCanReportLoad() {
        Map<Integer, PartitionInfo.Load> loads = new HashMap<>();
        for (int p = 0; p < PARTITIONS; p++) loads.put(p, new PartitionInfo.Load(p, 100));
        var copies = new ArrayList<>(activeCopies());
        var table = PartitionTable.of(List.of(a, b), PARTITIONS, 1);
        int syncing = IntStream.range(0, PARTITIONS)
                .filter(p -> table.primary(p).equals(a))
                .findFirst()
                .orElseThrow();
        copies.set(syncing, new CopyStatus(syncing, ReplicaState.SYNCING, 1));
        var reports = Map.of(a.uuid(), new StorageReport(List.of(), copies, MemberInfo.OffHeap.NONE, 0, loads));
        var info = assemble(1, List.of(alive(a), alive(b), alive(lite)), reports, Set.of(b.uuid()));
        for (var p : info.partitions()) {
            if (p.primary().orElseThrow().equals(b) || p.id() == syncing)
                assertTrue(p.load().isEmpty());
            else assertEquals(loads.get(p.id()), p.load().orElseThrow());
        }
    }

    @Test
    void theNativeMemoryOfOffHeapMapsIsReportedPerMember() {
        Map<String, StorageReport> reports = allReport(a, b, c);
        MemberInfo.OffHeap native1 = new MemberInfo.OffHeap(1_000, 4_096, 1L << 20);
        reports.put(b.uuid(), new StorageReport(reports.get(b.uuid()).maps(), activeCopies(), native1, 0));

        ClusterInfo info = assemble(1, List.of(alive(a), alive(b), alive(c)), reports, Set.of());

        assertEquals(native1, info.members().get(1).storage().orElseThrow().offHeap());
        assertEquals(
                MemberInfo.OffHeap.NONE,
                info.members().get(0).storage().orElseThrow().offHeap());
        assertFalse(MemberInfo.OffHeap.NONE.present());
        assertTrue(native1.present());
    }

    @Test
    void blocksLackingACopyPutTheClusterAtRiskThoughEveryPartitionIsComplete() {
        Map<String, StorageReport> reports = allReport(a, b, c);
        reports.put(a.uuid(), new StorageReport(List.of(), activeCopies(), MemberInfo.OffHeap.NONE, 2));
        reports.put(c.uuid(), new StorageReport(List.of(), activeCopies(), MemberInfo.OffHeap.NONE, 5));

        ClusterInfo info = assemble(1, List.of(alive(a), alive(b), alive(c)), reports, Set.of());

        assertEquals(Redundancy.AT_RISK, info.redundancy());
        assertEquals(0, info.partitionsAtRisk());
        assertEquals(7, info.blocksAtRisk());
        assertTrue(info.toString().contains("AT_RISK (7 file blocks with fewer than 2 copies)"), info.toString());
    }

    @Test
    void tooFewDataMembersPutsEveryPartitionAtRisk() {
        ClusterInfo info = assemble(2, List.of(alive(a), alive(b)), allReport(a, b), Set.of());

        assertEquals(Redundancy.AT_RISK, info.redundancy());
        assertEquals(PARTITIONS, info.partitionsAtRisk());
        assertEquals(
                PARTITIONS,
                info.members().stream().mapToInt(MemberInfo::backups).sum()); // one backup each: only two members
    }

    @Test
    void aMemberThatDidNotAnswerLeavesItsPartitionsAtRiskAndItsStorageUnknown() {
        ClusterInfo info = assemble(1, List.of(alive(a), alive(b), alive(c)), allReport(a, c), Set.of(b.uuid()));

        PartitionTable table = PartitionTable.of(List.of(a, b, c), PARTITIONS, 1);
        long heldByB = java.util.stream.IntStream.range(0, PARTITIONS)
                .filter(p -> table.isReplica(p, b.uuid()))
                .count();
        assertEquals(Redundancy.AT_RISK, info.redundancy());
        assertEquals(heldByB, info.partitionsAtRisk());
        assertFalse(info.complete());
        assertEquals(Optional.empty(), info.members().get(1).storage());
        assertEquals(List.of(new MapInfo("m", 20, 200)), info.maps());
    }

    @Test
    void aCopyInTransferIsAMigrationAndNotYetComplete() {
        int partition = lastPartitionOf(c);
        Map<String, StorageReport> reports = allReport(a, b, c);
        List<CopyStatus> copies = new ArrayList<>(activeCopies());
        copies.set(partition, new CopyStatus(partition, ReplicaState.SYNCING, 1));
        reports.put(c.uuid(), new StorageReport(List.of(), copies, MemberInfo.OffHeap.NONE, 0));
        ClusterInfo info = assemble(1, List.of(alive(a), alive(b), alive(c)), reports, Set.of());

        assertEquals(Redundancy.AT_RISK, info.redundancy());
        assertEquals(1, info.partitionsAtRisk());
        assertEquals(List.of(new MigrationInfo(partition, c)), info.migrations());
    }

    @Test
    void aSuspectMembersCopiesDoNotCount() {
        ClusterInfo info = assemble(
                1,
                List.of(alive(a), alive(b), new MemberStatus(c, MemberInfo.State.SUSPECT, 0, 3)),
                allReport(a, b, c),
                Set.of());

        assertEquals(Redundancy.AT_RISK, info.redundancy());
        assertEquals(MemberInfo.State.SUSPECT, info.members().get(2).state());
        assertEquals(3, info.members().get(2).incarnation());
    }

    @Test
    void everyRecordIsReportedWithItsStateAndIncarnationInViewOrder() {
        List<MemberStatus> statuses = ClusterInfoCollector.statuses(List.of(
                new MemberRecord(c, 4, MemberState.DEAD),
                new MemberRecord(lite, 0, MemberState.LEFT),
                new MemberRecord(b, 2, MemberState.SUSPECT),
                new MemberRecord(a, 1, MemberState.ALIVE)));

        assertEquals(
                List.of(
                        new MemberStatus(a, MemberInfo.State.ALIVE, 0, 1),
                        new MemberStatus(b, MemberInfo.State.SUSPECT, 0, 2),
                        new MemberStatus(c, MemberInfo.State.DEAD, 0, 4),
                        new MemberStatus(lite, MemberInfo.State.LEFT, 0, 0)),
                statuses);
    }

    @Test
    void aDeadMemberIsListedButOwnsNothingAndIsNotAsked() {
        List<MemberStatus> statuses = ClusterInfoCollector.statuses(List.of(
                new MemberRecord(a, 0, MemberState.ALIVE),
                new MemberRecord(b, 1, MemberState.SUSPECT),
                new MemberRecord(c, 3, MemberState.DEAD)));
        ClusterInfo info = assemble(1, statuses, allReport(a, b), Set.of());

        assertEquals(3, info.members().size());
        MemberInfo dead = info.members().get(2);
        assertEquals(MemberInfo.State.DEAD, dead.state());
        assertEquals(3, dead.incarnation());
        assertEquals(0, dead.primaries() + dead.backups());
        assertEquals(Optional.empty(), dead.storage());
        assertTrue(info.complete(), "a dead member is not asked: its storage is not missing");
        assertEquals(MemberInfo.State.SUSPECT, info.members().get(1).state());
        assertEquals(Redundancy.AT_RISK, info.redundancy(), "the suspect's copies do not count");
    }

    @Test
    void onlyLiteMembersMeansNoDataMember() {
        Member otherLite = member("00000000-0000-4000-8000-0000000000fe", 5705, true);
        ClusterInfo info = assemble(lite, 1, List.of(alive(lite), alive(otherLite)), new HashMap<>(), Set.of());

        assertEquals(Redundancy.NO_DATA_MEMBER, info.redundancy());
        assertEquals(0, info.partitionsAtRisk());
        assertTrue(info.partitions().stream().allMatch(p -> p.primary().isEmpty()));
        assertTrue(info.complete());
    }

    @Test
    void anUnaskedDataMemberHasAnUnknownStorageButItsCopiesCount() {
        ClusterInfo info =
                assemble(1, List.of(alive(a), alive(b)), new HashMap<>(Map.of(a.uuid(), report(10))), Set.of());

        assertEquals(Redundancy.SAFE, info.redundancy());
        assertFalse(info.complete());
        assertEquals(List.of(new MapInfo("m", 10, 100)), info.maps());
    }

    private ClusterInfo assemble(
            int backups, List<MemberStatus> members, Map<String, StorageReport> reports, Set<String> silent) {
        return assemble(a, backups, members, reports, silent);
    }

    private static ClusterInfo assemble(
            Member self,
            int backups,
            List<MemberStatus> members,
            Map<String, StorageReport> reports,
            Set<String> silent) {
        // The partition table counts the view only, as the node's does: alive and suspected members.
        List<Member> counted = members.stream()
                .filter(s -> s.state() == MemberInfo.State.ALIVE || s.state() == MemberInfo.State.SUSPECT)
                .map(MemberStatus::member)
                .toList();
        PartitionTable table = PartitionTable.of(counted, PARTITIONS, backups);
        return ClusterInfoCollector.assemble("test", "dev", backups, self, members, table, reports, silent, List.of());
    }

    private int lastPartitionOf(Member m) {
        PartitionTable table = PartitionTable.of(List.of(a, b, c), PARTITIONS, 1);
        for (int p = PARTITIONS - 1; p >= 0; p--) {
            if (table.isReplica(p, m.uuid())) {
                return p;
            }
        }
        throw new AssertionError();
    }

    private static Map<String, StorageReport> allReport(Member... members) {
        Map<String, StorageReport> reports = new HashMap<>();
        for (Member m : members) {
            reports.put(m.uuid(), report(10));
        }
        return reports;
    }

    private static StorageReport report(long entries) {
        return new StorageReport(
                List.of(new MapStorage("m", entries, entries * 10, entries, entries * 10)),
                activeCopies(),
                MemberInfo.OffHeap.NONE,
                0);
    }

    /** An active copy of every partition: the collector only reads those of the member's own partitions. */
    private static List<CopyStatus> activeCopies() {
        return IntStream.range(0, PARTITIONS)
                .mapToObj(p -> new CopyStatus(p, ReplicaState.ACTIVE, 1))
                .toList();
    }

    private static MemberStatus alive(Member m) {
        return new MemberStatus(m, MemberInfo.State.ALIVE, 0, 0);
    }

    private static Member member(String uuid, int port, boolean lite) {
        return new Member(uuid, "127.0.0.1", port, lite);
    }
}
