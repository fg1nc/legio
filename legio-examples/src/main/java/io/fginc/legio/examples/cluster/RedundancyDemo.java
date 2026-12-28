package io.fginc.legio.examples.cluster;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.ChildNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.Locale;
import java.util.Map;
import java.util.stream.IntStream;

/**
 * Redundancy: every entry has a backup copy on another node (one by default,
 * {@code LEGIO_BACKUP_COUNT}). When a node dies, its backups take over and new copies are made, with
 * no node in charge: the data stays, and the cluster goes back to {@link Redundancy#SAFE} by itself.
 *
 * <p>Three nodes: two in this JVM, the third in a JVM of its own, killed with {@code kill -9} as a
 * crashed machine would be (no hand-over, no goodbye).
 *
 * <p>What you should see: the {@code clusterInfo()} table with 3 members, SAFE; after the kill,
 * AT_RISK with the partitions short of a copy; a little later SAFE on 2 members, and all 1,000
 * entries still readable.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=redundancy}.
 */
public final class RedundancyDemo {

    private static final int ENTRIES = 1_000;

    private RedundancyDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("redundancy");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode node1 = cluster.start(0);
            LegioNode node2 = cluster.start(1);
            ChildNode node3 = cluster.startInChildJvm(2);
            cluster.awaitMembers(3, node1, node2);

            Map<Integer, String> data = node1.memberMap("data");
            IntStream.range(0, ENTRIES).forEach(i -> data.put(i, "value " + i));

            out.step(String.format(Locale.ROOT, "3 members, %,d entries, each with 1 backup copy", ENTRIES));
            // clusterInfo() asks every member what it stores; info() would answer at once, locally.
            ClusterInfo before = DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);
            out.println(before);

            out.step("kill -9 the node on port " + node3.port());
            node3.kill();
            ClusterInfo atRisk = DemoCluster.awaitRedundancy(node1, Redundancy.AT_RISK);
            out.printf(
                    "redundancy %s: %d partitions short of a copy while the node is missing",
                    atRisk.redundancy(), atRisk.partitionsAtRisk());

            out.step("the survivors declare it dead, promote its backups and copy them again");
            ClusterInfo after = DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);
            cluster.awaitMembers(2, node1, node2);
            out.println(after);

            Map<Integer, String> dataOn2 = node2.memberMap("data");
            long found = IntStream.range(0, ENTRIES)
                    .filter(i -> ("value " + i).equals(dataOn2.get(i)))
                    .count();
            out.printf("node 2 reads %,d of the %,d entries", found, ENTRIES);
            Expect.that(found == ENTRIES, "no entry lost with the killed node");
        }
    }
}
