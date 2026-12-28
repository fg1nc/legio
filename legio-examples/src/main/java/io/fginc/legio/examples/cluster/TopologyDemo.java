package io.fginc.legio.examples.cluster;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.PlacementInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.Topology;
import io.fginc.legio.examples.ChildNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Topology: each node says where it runs, its zone and its host ({@code LEGIO_ZONE},
 * {@code LEGIO_HOST}, or {@link io.fginc.legio.LegioConfig.Builder#topology(Topology)}). The two copies of
 * each partition then go to two different zones, so losing a whole zone, both its machines at once,
 * loses no entry. Every node computes the same placement from the member list: no coordinator.
 *
 * <p>Six nodes in three zones of two hosts: four in this JVM (zones a and b), two in JVMs of their
 * own (zone c), killed together with {@code kill -9} as a zone outage would.
 *
 * <p>What you should see: the {@code clusterInfo()} table with a TOPOLOGY column and the line
 * "Placement: topology-aware, 3 zones, 6 hosts"; no partition with its two copies in one zone; after
 * the outage, SAFE on 4 members in 2 zones, and all 1,000 entries still readable.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=topology}.
 */
public final class TopologyDemo {

    private static final int ENTRIES = 1_000;

    private TopologyDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("topology");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(6)) {
            // Zones a and b in this JVM, one host per node.
            LegioNode a1 = cluster.start(0, c -> c.topology(Topology.of("zone-a", "host-1")));
            LegioNode a2 = cluster.start(1, c -> c.topology(Topology.of("zone-a", "host-2")));
            LegioNode b1 = cluster.start(2, c -> c.topology(Topology.of("zone-b", "host-3")));
            LegioNode b2 = cluster.start(3, c -> c.topology(Topology.of("zone-b", "host-4")));
            // Zone c in two other JVMs, so that it can crash.
            ChildNode c1 = cluster.startInChildJvm(4, Topology.of("zone-c", "host-5"));
            ChildNode c2 = cluster.startInChildJvm(5, Topology.of("zone-c", "host-6"));
            cluster.awaitMembers(6, a1, a2, b1, b2);

            Map<Integer, String> data = a1.memberMap("data");
            IntStream.range(0, ENTRIES).forEach(i -> data.put(i, "value " + i));

            out.step(String.format(Locale.ROOT, "6 members in 3 zones, %,d entries, 1 backup copy each", ENTRIES));
            ClusterInfo before = DemoCluster.awaitRedundancy(a1, Redundancy.SAFE);
            out.println(before);
            long sameZone = partitionsInOneZone(before);
            out.printf("partitions with both copies in one zone: %d of %d", sameZone, before.partitionCount());
            out.printf("copies per zone: %s", copiesPerZone(before));
            Expect.that(before.placement().topologyAware(), "placement follows the topology");
            Expect.that(sameZone == 0, "the two copies of every partition in two zones");

            out.step("zone-c goes down: kill -9 both its nodes at once");
            c1.kill();
            c2.kill();
            out.step("the survivors declare them dead, promote the backups and copy them again, in zones a and b");
            cluster.awaitMembers(4, a1, a2, b1, b2);
            ClusterInfo after = DemoCluster.awaitRedundancy(b2, Redundancy.SAFE);
            out.println(after);

            Map<Integer, String> onB2 = b2.memberMap("data");
            long found = IntStream.range(0, ENTRIES)
                    .filter(i -> ("value " + i).equals(onB2.get(i)))
                    .count();
            out.printf("node host-4 reads %,d of the %,d entries", found, ENTRIES);
            Expect.that(found == ENTRIES, "no entry lost with the whole zone");
            PlacementInfo placement = after.placement();
            Expect.that(
                    placement.zones() == 2 && !placement.degraded() && partitionsInOneZone(after) == 0,
                    "the copies spread again over the two remaining zones");
        }
    }

    private static long partitionsInOneZone(ClusterInfo info) {
        Map<Member, String> zones = zones(info);
        return info.partitions().stream()
                .filter(p -> p.replicas().stream().map(zones::get).distinct().count()
                        < p.replicas().size())
                .count();
    }

    private static Map<String, Long> copiesPerZone(ClusterInfo info) {
        Map<Member, String> zones = zones(info);
        return info.partitions().stream()
                .map(PartitionInfo::replicas)
                .flatMap(r -> r.stream().map(zones::get))
                .collect(Collectors.groupingBy(z -> z, java.util.TreeMap::new, Collectors.counting()));
    }

    private static Map<Member, String> zones(ClusterInfo info) {
        return info.members().stream()
                .collect(Collectors.toMap(MemberInfo::member, m -> m.topology().zone()));
    }
}
