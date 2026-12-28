package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.*;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ClusterInfoTextTest {

    private final Member a = new Member("3f2a9c1e-0000-4000-8000-000000000001", "10.0.0.11", 5701, false);
    private final Member b = new Member("7b0d44a2-0000-4000-8000-000000000002", "10.0.0.12", 5701, false);
    private final Member lite = new Member("c91e0b5f-0000-4000-8000-000000000003", "10.0.0.13", 5701, true);

    @Test
    void rendersAnAlignedTable() {
        ClusterInfo info = new ClusterInfo(
                "shop",
                "0.1.0",
                271,
                1,
                a,
                true,
                List.of(
                        new MemberInfo(
                                a,
                                true,
                                MemberInfo.State.ALIVE,
                                0,
                                0,
                                136,
                                135,
                                Optional.of(new MemberInfo.Storage(512, 49_152, 498, 47_821, 2, 10_240)),
                                Map.of()),
                        new MemberInfo(
                                b,
                                false,
                                MemberInfo.State.ALIVE,
                                0,
                                0,
                                135,
                                136,
                                Optional.of(new MemberInfo.Storage(498, 47_821, 512, 49_152, 2, 10_240)),
                                Map.of()),
                        new MemberInfo(
                                lite,
                                false,
                                MemberInfo.State.ALIVE,
                                0,
                                0,
                                0,
                                0,
                                Optional.of(MemberInfo.Storage.EMPTY),
                                Map.of())),
                Redundancy.SAFE,
                0,
                List.of(),
                List.of(new MapInfo("orders", 1010, 96_973)),
                List.of());

        assertEquals("""
                Cluster 'shop', version 0.1.0, 271 partitions, 1 backup, redundancy SAFE
                  MEMBER                           ROLE  STATE  PRIMARIES  BACKUPS  ENTRIES     BYTES  BACKUP ENTRIES  BACKUP BYTES  BLOCKS  BLOCK BYTES
                  10.0.0.11:5701 (3f2a9c1e) local  data  ALIVE        136      135      512  48.0 KiB             498      46.7 KiB       2     10.0 KiB
                  10.0.0.12:5701 (7b0d44a2)        data  ALIVE        135      136      498  46.7 KiB             512      48.0 KiB       2     10.0 KiB
                  10.0.0.13:5701 (c91e0b5f)        lite  ALIVE          0        0        0       0 B               0           0 B       0          0 B
                  MAP     ENTRIES     BYTES
                  orders     1010  94.7 KiB
                """, info.toString());
    }

    @Test
    void listsTheNativeMemoryOfTheMembersThatKeepMapsOffHeap() {
        ClusterInfo info = new ClusterInfo(
                "shop",
                "0.1.0",
                271,
                1,
                a,
                true,
                List.of(
                        new MemberInfo(
                                a,
                                true,
                                MemberInfo.State.ALIVE,
                                0,
                                0,
                                136,
                                135,
                                Optional.of(new MemberInfo.Storage(
                                        512,
                                        49_152,
                                        498,
                                        47_821,
                                        2,
                                        10_240,
                                        new MemberInfo.OffHeap(62_669, 131_072, 1L << 30))),
                                Map.of()),
                        new MemberInfo(
                                b,
                                false,
                                MemberInfo.State.ALIVE,
                                0,
                                0,
                                135,
                                136,
                                Optional.of(new MemberInfo.Storage(
                                        498,
                                        47_821,
                                        512,
                                        49_152,
                                        2,
                                        10_240,
                                        new MemberInfo.OffHeap(61_235, 131_072, Long.MAX_VALUE))),
                                Map.of()),
                        new MemberInfo(
                                lite,
                                false,
                                MemberInfo.State.ALIVE,
                                0,
                                0,
                                0,
                                0,
                                Optional.of(MemberInfo.Storage.EMPTY),
                                Map.of())),
                Redundancy.SAFE,
                0,
                List.of(),
                List.of(new MapInfo("orders", 1010, 96_973)),
                List.of());

        assertEquals("""
                Cluster 'shop', version 0.1.0, 271 partitions, 1 backup, redundancy SAFE
                  MEMBER                           ROLE  STATE  PRIMARIES  BACKUPS  ENTRIES     BYTES  BACKUP ENTRIES  BACKUP BYTES  BLOCKS  BLOCK BYTES
                  10.0.0.11:5701 (3f2a9c1e) local  data  ALIVE        136      135      512  48.0 KiB             498      46.7 KiB       2     10.0 KiB
                  10.0.0.12:5701 (7b0d44a2)        data  ALIVE        135      136      498  46.7 KiB             512      48.0 KiB       2     10.0 KiB
                  10.0.0.13:5701 (c91e0b5f)        lite  ALIVE          0        0        0       0 B               0           0 B       0          0 B
                  OFF-HEAP                       USED   RESERVED    LIMIT
                  10.0.0.11:5701 (3f2a9c1e)  61.2 KiB  128.0 KiB  1.0 GiB
                  10.0.0.12:5701 (7b0d44a2)  59.8 KiB  128.0 KiB     none
                  MAP     ENTRIES     BYTES
                  orders     1010  94.7 KiB
                """, info.toString());
    }

    @Test
    void showsTheTopologyAndThePlacementWhenMembersDeclareOne() {
        ClusterInfo info = new ClusterInfo(
                "shop",
                "0.1.0",
                271,
                2,
                a,
                true,
                List.of(
                        new MemberInfo(
                                a,
                                true,
                                MemberInfo.State.ALIVE,
                                0,
                                0,
                                136,
                                271,
                                Optional.of(MemberInfo.Storage.EMPTY),
                                Map.of(),
                                Topology.of("eu-1a", "node-1")),
                        new MemberInfo(
                                b,
                                false,
                                MemberInfo.State.ALIVE,
                                0,
                                0,
                                135,
                                271,
                                Optional.of(MemberInfo.Storage.EMPTY),
                                Map.of(),
                                Topology.of("eu-1b", "node-2"))),
                Redundancy.AT_RISK,
                271,
                List.of(),
                List.of(),
                List.of(),
                List.of(),
                List.of(),
                new PlacementInfo(true, 2, 0, 2, 271, List.of()),
                12);

        assertEquals(
                List.of(
                        "  MEMBER                           ROLE  STATE  TOPOLOGY        PRIMARIES  BACKUPS  ENTRIES"
                                + "  BYTES  BACKUP ENTRIES  BACKUP BYTES  BLOCKS  BLOCK BYTES",
                        "  10.0.0.11:5701 (3f2a9c1e) local  data  ALIVE  eu-1a/-/node-1        136      271        0"
                                + "    0 B               0           0 B       0          0 B",
                        "  10.0.0.12:5701 (7b0d44a2)        data  ALIVE  eu-1b/-/node-2        135      271        0"
                                + "    0 B               0           0 B       0          0 B",
                        "  Placement: topology-aware, 2 zones, 2 hosts, DEGRADED: 271 partitions with two copies on one"
                                + " host, rack or zone"),
                info.toString().lines().skip(1).limit(4).toList());
        assertTrue(
                info.toString().contains("AT_RISK (271 partitions and 12 file blocks with fewer than 3 copies)"),
                info.toString());
    }

    @Test
    void showsRiskTransfersAndUnknownStorage() {
        List<MigrationInfo> migrations = java.util.stream.IntStream.range(0, 12)
                .mapToObj(p -> new MigrationInfo(p, b))
                .toList();
        ClusterInfo info = new ClusterInfo(
                "shop",
                "dev",
                271,
                2,
                a,
                false,
                List.of(
                        new MemberInfo(
                                a,
                                true,
                                MemberInfo.State.ALIVE,
                                0,
                                0,
                                136,
                                135,
                                Optional.of(MemberInfo.Storage.EMPTY),
                                Map.of()),
                        new MemberInfo(b, false, MemberInfo.State.SUSPECT, 0, 4, 135, 136, Optional.empty(), Map.of())),
                Redundancy.AT_RISK,
                271,
                migrations,
                List.of(),
                List.of());

        assertEquals("""
                Cluster 'shop', version dev, 271 partitions, 2 backups, redundancy AT_RISK (271 partitions with fewer than 3 copies)
                  MEMBER                           ROLE  STATE    PRIMARIES  BACKUPS  ENTRIES  BYTES  BACKUP ENTRIES  BACKUP BYTES  BLOCKS  BLOCK BYTES
                  10.0.0.11:5701 (3f2a9c1e) local  data  ALIVE          136      135        0    0 B               0           0 B       0          0 B
                  10.0.0.12:5701 (7b0d44a2)        data  SUSPECT        135      136        ?      ?               ?             ?       ?            ?
                  No map
                  Transfers: 12 partition copies in progress: 0 -> 10.0.0.12:5701 (7b0d44a2), 1 -> 10.0.0.12:5701 (7b0d44a2), \
                2 -> 10.0.0.12:5701 (7b0d44a2), 3 -> 10.0.0.12:5701 (7b0d44a2), 4 -> 10.0.0.12:5701 (7b0d44a2), \
                5 -> 10.0.0.12:5701 (7b0d44a2), 6 -> 10.0.0.12:5701 (7b0d44a2), 7 -> 10.0.0.12:5701 (7b0d44a2), \
                8 -> 10.0.0.12:5701 (7b0d44a2), 9 -> 10.0.0.12:5701 (7b0d44a2), ...
                  ?: storage of 1 member unknown (LegioNode.info() knows the local member only; LegioNode.clusterInfo() asks \
                every member); the maps count the others only
                """, info.toString());
    }

    @Test
    void bytesUsePowersOf1024() {
        assertEquals("0 B", ClusterInfoText.bytes(0));
        assertEquals("1023 B", ClusterInfoText.bytes(1023));
        assertEquals("1.0 KiB", ClusterInfoText.bytes(1024));
        assertEquals("1.5 MiB", ClusterInfoText.bytes(3 * 512 * 1024));
        assertEquals("8.0 EiB", ClusterInfoText.bytes(Long.MAX_VALUE));
    }

    @Test
    void noDataMemberSaysWhy() {
        ClusterInfo info = new ClusterInfo(
                "c",
                "dev",
                271,
                1,
                lite,
                true,
                List.of(new MemberInfo(
                        lite,
                        true,
                        MemberInfo.State.ALIVE,
                        0,
                        0,
                        0,
                        0,
                        Optional.of(MemberInfo.Storage.EMPTY),
                        Map.of())),
                Redundancy.NO_DATA_MEMBER,
                0,
                List.of(),
                List.of(),
                List.of());

        assertEquals(
                "Cluster 'c', version dev, 271 partitions, 1 backup, redundancy NO_DATA_MEMBER (only lite members:"
                        + " map operations fail)",
                info.toString().lines().findFirst().orElseThrow());
    }

    @Test
    void listsTheQuorumOfProtectedMaps() {
        ClusterInfo info = new ClusterInfo(
                "c",
                "dev",
                271,
                1,
                lite,
                true,
                List.of(),
                Redundancy.SAFE,
                0,
                List.of(),
                List.of(),
                List.of(),
                List.of(),
                List.of(
                        new QuorumInfo("accounts", 3, MapConfig.QuorumOn.READS_AND_WRITES, 2),
                        new QuorumInfo("orders-*", 2, MapConfig.QuorumOn.WRITES, 2)));

        assertEquals(
                List.of(
                        "  QUORUM    STATE    ON                MIN  SEEN",
                        "  accounts  MISSING  READS_AND_WRITES    3     2",
                        "  orders-*  present  WRITES              2     2"),
                info.toString().lines().skip(3).toList());
    }
}
