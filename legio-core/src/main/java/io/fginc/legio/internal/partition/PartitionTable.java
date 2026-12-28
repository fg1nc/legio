package io.fginc.legio.internal.partition;

import io.fginc.legio.Member;
import io.fginc.legio.PlacementInfo;
import io.fginc.legio.Topology;
import io.fginc.legio.internal.serial.AffinityFrame;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Which members hold each partition, computed the same way on every node from the member list
 * (rendezvous hashing): first replica is the primary, the next ones the backups. Removing a member
 * keeps the others' order, so its backup becomes primary; adding one moves about 1/n of partitions.
 *
 * <p>Only data members hold partitions: lite members are left out of the ranking, so adding or
 * removing one changes nothing. Without any data member, every partition has no replica.
 *
 * <p><b>Topology.</b> When every data member declares a {@link Topology}, the primary is still the
 * best ranked member, and each backup is the best ranked member that shares the fewest hosts, then
 * racks, then zones with the copies chosen before it: copies go to distinct hosts first, then
 * distinct racks and zones, as far as the members allow. With a single zone, rack and distinct
 * hosts, this is the ranking itself. When a data member declares none, the topology is ignored
 * ({@link PlacementInfo#undeclared()}): members of a previous version, which ignore it, then compute
 * the same table during a rolling upgrade.
 */
public final class PartitionTable {

    private final Member[][] replicas;

    private final List<String> reserved;

    private final PlacementInfo placement;

    public List<String> reserved() {
        return reserved;
    }

    private PartitionTable(Member[][] replicas) {
        this(replicas, List.of(), PlacementInfo.NONE);
    }

    private PartitionTable(Member[][] replicas, List<String> reserved, PlacementInfo placement) {
        this.reserved = List.copyOf(reserved);
        this.replicas = replicas;
        this.placement = placement;
    }

    /** {@code members} may include lite members; they get no partition. Ignores topology. */
    public static PartitionTable of(List<Member> members, int partitionCount, int backupCount) {
        return of(members, partitionCount, backupCount, List.of(), Map.of());
    }

    /**
     * @param reserved   uuids of absent members kept in the ranking: their copies are left out
     * @param topologies declared topology of each member, by uuid; a member missing here declares none
     */
    public static PartitionTable of(
            List<Member> members,
            int partitionCount,
            int backupCount,
            List<String> reserved,
            Map<String, Topology> topologies) {
        List<Member> holders = members.stream().filter(m -> !m.lite()).toList();
        Member[][] replicas = new Member[partitionCount][];
        int copies = Math.min(holders.size(), backupCount + 1);
        List<Member> undeclared =
                holders.stream().filter(m -> !topologies.containsKey(m.uuid())).toList();
        boolean aware = !holders.isEmpty() && undeclared.isEmpty();
        Site[] sites = aware ? sites(holders, topologies) : null;
        boolean zoned = sites != null
                && Arrays.stream(sites)
                                .map(Site::zone)
                                .filter(z -> z >= 0)
                                .distinct()
                                .count()
                        > 1;
        boolean racked = sites != null
                && Arrays.stream(sites)
                                .map(Site::rack)
                                .filter(r -> r >= 0)
                                .distinct()
                                .count()
                        > 1;
        int degraded = 0;
        for (int p = 0; p < partitionCount; p++) {
            int partition = p;
            Integer[] ranked = new Integer[holders.size()];
            for (int i = 0; i < ranked.length; i++) {
                ranked[i] = i;
            }
            long[] scores = new long[holders.size()];
            for (int i = 0; i < scores.length; i++) {
                scores[i] = score(holders.get(i), partition);
            }
            Arrays.sort(
                    ranked,
                    Comparator.comparingLong((Integer i) -> scores[i])
                            .reversed()
                            .thenComparing(i -> holders.get(i).uuid()));
            int[] chosen = sites == null ? firsts(ranked, copies) : spread(ranked, copies, sites);
            if (sites != null && shares(chosen, sites, zoned, racked)) {
                degraded++;
            }
            replicas[p] = Arrays.stream(chosen)
                    .mapToObj(holders::get)
                    .filter(m -> !reserved.contains(m.uuid()))
                    .toArray(Member[]::new);
        }
        PlacementInfo placement = placement(holders, topologies, aware, degraded, undeclared);
        return new PartitionTable(replicas, reserved, placement);
    }

    /**
     * Where a data member runs, as small ids; levels nest (ids are equal only when the enclosing
     * levels are). An undeclared zone or rack is -1: it shares nothing.
     */
    private record Site(int zone, int rack, int host) {}

    private static Site[] sites(List<Member> holders, Map<String, Topology> topologies) {
        Map<List<String>, Integer> ids = new HashMap<>();
        Site[] sites = new Site[holders.size()];
        for (int i = 0; i < sites.length; i++) {
            Member m = holders.get(i);
            Topology t = topologies.get(m.uuid());
            // An undeclared host is the member's own: never shared.
            String host = t.host().isEmpty() ? "\u0000" + m.uuid() : t.host();
            sites[i] = new Site(
                    t.zone().isEmpty() ? -1 : ids.computeIfAbsent(List.of("z", t.zone()), k -> ids.size()),
                    t.rack().isEmpty() ? -1 : ids.computeIfAbsent(List.of("r", t.zone(), t.rack()), k -> ids.size()),
                    ids.computeIfAbsent(List.of("h", t.zone(), t.rack(), host), k -> ids.size()));
        }
        return sites;
    }

    private static int[] firsts(Integer[] ranked, int copies) {
        int[] chosen = new int[copies];
        for (int c = 0; c < copies; c++) {
            chosen[c] = ranked[c];
        }
        return chosen;
    }

    /**
     * The best ranked member first, then, for each further copy, the best ranked member with the
     * fewest hosts, then racks, then zones in common with the copies already chosen.
     */
    private static int[] spread(Integer[] ranked, int copies, Site[] sites) {
        int[] chosen = new int[copies];
        boolean[] taken = new boolean[ranked.length];
        for (int c = 0; c < copies; c++) {
            int best = -1;
            long bestConflicts = Long.MAX_VALUE;
            for (int r = 0; r < ranked.length && bestConflicts > 0; r++) {
                if (taken[r]) continue;
                long conflicts = conflicts(sites[ranked[r]], chosen, c, sites);
                if (conflicts < bestConflicts) {
                    best = r;
                    bestConflicts = conflicts;
                }
            }
            taken[best] = true;
            chosen[c] = ranked[best];
        }
        return chosen;
    }

    /** Copies among the first {@code count} chosen on the same host, rack and zone, as one number ordered host first. */
    private static long conflicts(Site candidate, int[] chosen, int count, Site[] sites) {
        long hosts = 0;
        long racks = 0;
        long zones = 0;
        for (int i = 0; i < count; i++) {
            Site other = sites[chosen[i]];
            if (candidate.zone() >= 0 && other.zone() == candidate.zone()) zones++;
            if (candidate.rack() >= 0 && other.rack() == candidate.rack()) racks++;
            if (other.host() == candidate.host()) hosts++;
        }
        // Each count is at most the number of copies, below 2^20: the three compare as one long.
        return (hosts << 40) | (racks << 20) | zones;
    }

    /**
     * True when two copies share a host, or a rack or zone when the members span several: a cluster
     * in a single zone is not degraded for keeping every copy in it.
     */
    private static boolean shares(int[] chosen, Site[] sites, boolean zoned, boolean racked) {
        Set<Integer> zones = new HashSet<>();
        Set<Integer> racks = new HashSet<>();
        Set<Integer> hosts = new HashSet<>();
        for (int i : chosen) {
            Site site = sites[i];
            if ((zoned && site.zone() >= 0 && !zones.add(site.zone()))
                    || (racked && site.rack() >= 0 && !racks.add(site.rack()))
                    || !hosts.add(site.host())) {
                return true;
            }
        }
        return false;
    }

    private static PlacementInfo placement(
            List<Member> holders,
            Map<String, Topology> topologies,
            boolean aware,
            int degraded,
            List<Member> undeclared) {
        Set<String> zones = new HashSet<>();
        Set<List<String>> racks = new HashSet<>();
        Set<List<String>> hosts = new HashSet<>();
        for (Member m : holders) {
            Topology t = topologies.get(m.uuid());
            if (t == null) continue;
            if (!t.zone().isEmpty()) zones.add(t.zone());
            if (!t.rack().isEmpty()) racks.add(List.of(t.zone(), t.rack()));
            hosts.add(List.of(t.zone(), t.rack(), t.host().isEmpty() ? "\u0000" + m.uuid() : t.host()));
        }
        if (hosts.isEmpty()) {
            return PlacementInfo.NONE;
        }
        return new PlacementInfo(aware, zones.size(), racks.size(), hosts.size(), degraded, undeclared);
    }

    /** How the copies are spread over the members' topology. */
    public PlacementInfo placement() {
        return placement;
    }

    public static PartitionTable empty(int partitionCount) {
        Member[][] replicas = new Member[partitionCount][];
        Arrays.fill(replicas, new Member[0]);
        return new PartitionTable(replicas);
    }

    public int partitionCount() {
        return replicas.length;
    }

    /** Null while the node is not part of a cluster, or when the cluster has no data member. */
    public Member primary(int partition) {
        Member[] r = replicas[partition];
        return r.length == 0 ? null : r[0];
    }

    public List<Member> replicas(int partition) {
        return List.of(replicas[partition]);
    }

    public boolean isReplica(int partition, String uuid) {
        for (Member m : replicas[partition]) {
            if (m.uuid().equals(uuid)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The partition of a stored key: from the hash in its header for a key with an affinity
     * ({@link AffinityFrame}), otherwise from all its bytes.
     */
    public static int partitionOf(byte[] key, int partitionCount) {
        return Math.floorMod(mix32(AffinityFrame.placementHash(key)), partitionCount);
    }

    private static long score(Member member, int partition) {
        return mix64(uuidHash(member.uuid()) ^ (partition * 0x9E3779B97F4A7C15L));
    }

    private static long uuidHash(String uuid) {
        try {
            UUID u = UUID.fromString(uuid);
            return u.getMostSignificantBits() ^ (u.getLeastSignificantBits() * 31);
        } catch (IllegalArgumentException e) {
            return uuid.hashCode();
        }
    }

    /** MurmurHash3 finalizers: spread close inputs over the whole range. */
    private static long mix64(long k) {
        k ^= k >>> 33;
        k *= 0xff51afd7ed558ccdL;
        k ^= k >>> 33;
        k *= 0xc4ceb9fe1a85ec53L;
        k ^= k >>> 33;
        return k;
    }

    private static int mix32(int h) {
        h ^= h >>> 16;
        h *= 0x85ebca6b;
        h ^= h >>> 13;
        h *= 0xc2b2ae35;
        h ^= h >>> 16;
        return h;
    }
}
