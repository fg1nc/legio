package io.fginc.legio.internal.partition;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.PlacementInfo;
import io.fginc.legio.Topology;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class PartitionTableTest {

    private static final int PARTITIONS = 271;

    private final SplittableRandom random = new SplittableRandom(53);

    @Test
    void withoutTopologyTheTableIsTheRankingOfBefore() {
        for (int n = 1; n <= 9; n++) {
            List<Member> members = members(n);
            for (int backups = 0; backups <= 3; backups++) {
                PartitionTable table = PartitionTable.of(members, PARTITIONS, backups, List.of(), Map.of());
                assertEquals(ranking(members, backups), replicas(table), n + " members, " + backups + " backups");
                assertEquals(PlacementInfo.NONE, table.placement());
            }
        }
    }

    @Test
    void aUniformTopologyGivesTheSameTableAsNone() {
        List<Member> members = members(6);
        Map<String, Topology> sameZone = new HashMap<>();
        for (int i = 0; i < members.size(); i++) {
            sameZone.put(members.get(i).uuid(), Topology.of("zone-a", "host-" + i));
        }
        for (int backups = 0; backups <= 3; backups++) {
            PartitionTable table = PartitionTable.of(members, PARTITIONS, backups, List.of(), sameZone);
            assertEquals(ranking(members, backups), replicas(table));
            PlacementInfo placement = table.placement();
            assertTrue(placement.topologyAware());
            assertEquals(1, placement.zones());
            assertEquals(6, placement.hosts());
            // A single zone is no degradation: there is nothing to spread over.
            assertEquals(0, placement.degradedPartitions());
        }
    }

    @Test
    void copiesGoToDistinctZonesAndThePrimariesDoNotMove() {
        List<Member> members = members(6);
        Map<String, Topology> topologies = threeZonesOfTwoHosts(members);
        for (int backups = 1; backups <= 2; backups++) {
            PartitionTable table = PartitionTable.of(members, PARTITIONS, backups, List.of(), topologies);
            List<List<Member>> ranked = ranking(members, backups);
            for (int p = 0; p < PARTITIONS; p++) {
                List<Member> copies = table.replicas(p);
                assertEquals(backups + 1, copies.size());
                assertEquals(backups + 1, zones(copies, topologies).size(), "partition " + p + ": " + copies);
                assertEquals(ranked.get(p).getFirst(), copies.getFirst(), "same primary as the ranking");
            }
            assertEquals(new PlacementInfo(true, 3, 0, 6, 0, List.of()), table.placement());
        }
    }

    @Test
    void everyMemberHoldsItsShareOfCopies() {
        List<Member> members = members(6);
        PartitionTable table = PartitionTable.of(members, PARTITIONS, 1, List.of(), threeZonesOfTwoHosts(members));
        Map<Member, Integer> primaries = new HashMap<>();
        Map<Member, Integer> copies = new HashMap<>();
        for (int p = 0; p < PARTITIONS; p++) {
            primaries.merge(table.primary(p), 1, Integer::sum);
            table.replicas(p).forEach(m -> copies.merge(m, 1, Integer::sum));
        }
        double share = 2.0 * PARTITIONS / members.size();
        for (Member m : members) {
            int held = copies.get(m);
            assertTrue(held > share * 0.75 && held < share * 1.25, m + " holds " + held + " copies, share " + share);
            assertTrue(primaries.get(m) > PARTITIONS / 6 * 0.6, m + " is primary of " + primaries.get(m));
        }
    }

    @Test
    void losingAZoneLosesOneCopyAtMostAndTheRestSpreadsOverTheOtherZones() {
        List<Member> members = members(6);
        Map<String, Topology> topologies = threeZonesOfTwoHosts(members);
        PartitionTable before = PartitionTable.of(members, PARTITIONS, 1, List.of(), topologies);
        List<Member> zoneC = members.stream()
                .filter(m -> topologies.get(m.uuid()).zone().equals("zone-c"))
                .toList();
        for (int p = 0; p < PARTITIONS; p++) {
            assertFalse(zoneC.containsAll(before.replicas(p)), "partition " + p + " only in zone-c");
        }
        List<Member> remaining = new ArrayList<>(members);
        remaining.removeAll(zoneC);
        PartitionTable after = PartitionTable.of(remaining, PARTITIONS, 1, List.of(), topologies);
        for (int p = 0; p < PARTITIONS; p++) {
            assertEquals(2, zones(after.replicas(p), topologies).size());
        }
        assertEquals(new PlacementInfo(true, 2, 0, 4, 0, List.of()), after.placement());
    }

    @Test
    void withFewerZonesThanCopiesTheCopiesStillGoToDistinctHostsAndThePlacementIsDegraded() {
        List<Member> members = members(4);
        Map<String, Topology> topologies = new HashMap<>();
        for (int i = 0; i < 4; i++) {
            topologies.put(members.get(i).uuid(), Topology.of(i < 2 ? "zone-a" : "zone-b", "host-" + i));
        }
        PartitionTable table = PartitionTable.of(members, PARTITIONS, 2, List.of(), topologies);
        for (int p = 0; p < PARTITIONS; p++) {
            assertEquals(2, zones(table.replicas(p), topologies).size(), "both zones used");
        }
        assertEquals(PARTITIONS, table.placement().degradedPartitions());
        assertTrue(table.placement().degraded());
    }

    @Test
    void twoMembersOnOneHostNeverHoldTheSameTwoCopies() {
        List<Member> members = members(4);
        Map<String, Topology> topologies = new HashMap<>();
        // Two processes on host-0, one each on host-1 and host-2; no zone.
        String[] hosts = {"host-0", "host-0", "host-1", "host-2"};
        for (int i = 0; i < 4; i++) {
            topologies.put(members.get(i).uuid(), new Topology("", "", hosts[i]));
        }
        PartitionTable table = PartitionTable.of(members, PARTITIONS, 1, List.of(), topologies);
        for (int p = 0; p < PARTITIONS; p++) {
            Set<String> used = table.replicas(p).stream()
                    .map(m -> topologies.get(m.uuid()).host())
                    .collect(Collectors.toSet());
            assertEquals(2, used.size(), "partition " + p);
        }
        assertEquals(new PlacementInfo(true, 0, 0, 3, 0, List.of()), table.placement());
    }

    @Test
    void aMemberWithoutTopologyMakesThePlacementIgnoreIt() {
        List<Member> members = members(6);
        Map<String, Topology> topologies = threeZonesOfTwoHosts(members);
        topologies.remove(members.get(4).uuid());
        PartitionTable table = PartitionTable.of(members, PARTITIONS, 1, List.of(), topologies);
        assertEquals(ranking(members, 1), replicas(table), "same table as a member of the previous version");
        PlacementInfo placement = table.placement();
        assertFalse(placement.topologyAware());
        assertEquals(List.of(members.get(4)), placement.undeclared());
        assertTrue(placement.degraded());
    }

    @Test
    void liteMembersNeitherHoldCopiesNorNeedATopology() {
        List<Member> members = new ArrayList<>(members(6));
        Map<String, Topology> topologies = threeZonesOfTwoHosts(members);
        Member lite = new Member(new UUID(random.nextLong(), random.nextLong()).toString(), "lite", 5701, true);
        members.add(lite);
        PartitionTable table = PartitionTable.of(members, PARTITIONS, 1, List.of(), topologies);
        assertTrue(table.placement().topologyAware());
        for (int p = 0; p < PARTITIONS; p++) {
            assertFalse(table.replicas(p).contains(lite));
        }
    }

    @Test
    void aReservedMemberKeepsItsPlaceSoItsReturnMovesNothing() {
        List<Member> members = members(6);
        Map<String, Topology> topologies = threeZonesOfTwoHosts(members);
        PartitionTable full = PartitionTable.of(members, PARTITIONS, 1, List.of(), topologies);
        Member absent = members.get(2);
        PartitionTable reserved = PartitionTable.of(members, PARTITIONS, 1, List.of(absent.uuid()), topologies);
        for (int p = 0; p < PARTITIONS; p++) {
            List<Member> expected = new ArrayList<>(full.replicas(p));
            expected.remove(absent);
            assertEquals(expected, reserved.replicas(p));
        }
    }

    @Test
    void theTableDoesNotDependOnTheOrderOfTheMemberList() {
        List<Member> members = members(6);
        Map<String, Topology> topologies = threeZonesOfTwoHosts(members);
        List<Member> reversed = new ArrayList<>(members.reversed());
        assertEquals(
                replicas(PartitionTable.of(members, PARTITIONS, 2, List.of(), topologies)),
                replicas(PartitionTable.of(reversed, PARTITIONS, 2, List.of(), topologies)));
    }

    @Test
    void addingAMemberMovesAboutAsManyCopiesWithTopologyAsWithout() {
        List<Member> members = members(7);
        Map<String, Topology> topologies = threeZonesOfTwoHosts(members.subList(0, 6));
        topologies.put(members.get(6).uuid(), Topology.of("zone-a", "host-6"));
        List<Member> six = members.subList(0, 6);
        int plain = moved(PartitionTable.of(six, PARTITIONS, 1), PartitionTable.of(members, PARTITIONS, 1));
        int aware = moved(
                PartitionTable.of(six, PARTITIONS, 1, List.of(), topologies),
                PartitionTable.of(members, PARTITIONS, 1, List.of(), topologies));
        // A seventh member takes about 2 * 271 / 7 = 77 copies either way.
        assertTrue(plain < 2 * PARTITIONS / 7 * 1.4, "without topology " + plain);
        assertTrue(aware < 2 * PARTITIONS / 7 * 1.6, "with topology " + aware + ", without " + plain);
    }

    /** Copies created by going from {@code before} to {@code after}: what has to be transferred. */
    static int moved(PartitionTable before, PartitionTable after) {
        int moved = 0;
        for (int p = 0; p < before.partitionCount(); p++) {
            Set<Member> old = new HashSet<>(before.replicas(p));
            moved += (int)
                    after.replicas(p).stream().filter(m -> !old.contains(m)).count();
        }
        return moved;
    }

    private List<Member> members(int n) {
        List<Member> members = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            members.add(
                    new Member(new UUID(random.nextLong(), random.nextLong()).toString(), "10.0.0." + i, 5701, false));
        }
        return members;
    }

    /** Members 0-1 in zone-a, 2-3 in zone-b, 4-5 in zone-c, each on its own host. */
    static Map<String, Topology> threeZonesOfTwoHosts(List<Member> members) {
        Map<String, Topology> topologies = new HashMap<>();
        for (int i = 0; i < members.size(); i++) {
            topologies.put(members.get(i).uuid(), Topology.of("zone-" + (char) ('a' + i / 2), "host-" + i));
        }
        return topologies;
    }

    private static Set<String> zones(List<Member> copies, Map<String, Topology> topologies) {
        return copies.stream().map(m -> topologies.get(m.uuid()).zone()).collect(Collectors.toSet());
    }

    private static List<List<Member>> replicas(PartitionTable table) {
        List<List<Member>> all = new ArrayList<>();
        for (int p = 0; p < table.partitionCount(); p++) {
            all.add(table.replicas(p));
        }
        return all;
    }

    /**
     * The placement without topology, written out independently of {@link PartitionTable}: members
     * sorted by their rendezvous score for the partition, best first, ties by uuid; the first
     * {@code backups + 1} hold it.
     */
    private static List<List<Member>> ranking(List<Member> members, int backups) {
        List<List<Member>> all = new ArrayList<>();
        for (int p = 0; p < PARTITIONS; p++) {
            long salt = p * 0x9E3779B97F4A7C15L;
            Function<Member, Long> score = m -> {
                UUID u = UUID.fromString(m.uuid());
                return mix64((u.getMostSignificantBits() ^ (u.getLeastSignificantBits() * 31)) ^ salt);
            };
            all.add(members.stream()
                    .sorted(Comparator.comparing(score).reversed().thenComparing(Member::uuid))
                    .limit(Math.min(members.size(), backups + 1))
                    .toList());
        }
        return all;
    }

    private static long mix64(long k) {
        k ^= k >>> 33;
        k *= 0xff51afd7ed558ccdL;
        k ^= k >>> 33;
        k *= 0xc4ceb9fe1a85ec53L;
        k ^= k >>> 33;
        return k;
    }
}
