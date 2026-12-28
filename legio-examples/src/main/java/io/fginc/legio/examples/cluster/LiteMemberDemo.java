package io.fginc.legio.examples.cluster;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.IntStream;

/**
 * A lite member: an application that joins the cluster (member list, partition table, each
 * operation sent straight to the key's owner) but stores no partition. Starting or stopping it moves
 * no data, which suits an application that restarts often, while the data lives on stable members.
 * Enabled by {@code LegioConfig.builder().liteMember(true)} or {@code LEGIO_LITE_MEMBER=true}.
 *
 * <p>What you should see: the lite member writing and reading 1,000 entries; the table with the
 * lite member holding no partition and no entry; the partition placement identical once it left.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=lite}.
 */
public final class LiteMemberDemo {

    private static final int ENTRIES = 1_000;

    private LiteMemberDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("lite");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            // Two data members, stable; then the application, as a lite member.
            LegioNode data1 = cluster.start(0);
            LegioNode data2 = cluster.start(1);
            LegioNode app = cluster.start(2, config -> config.liteMember(true));
            cluster.awaitMembers(3, data1, data2, app);
            out.println("the application's node: " + app.localMember() + ", lite() = "
                    + app.localMember().lite());

            out.step(String.format(Locale.ROOT, "the lite member writes and reads %,d entries", ENTRIES));
            Map<Integer, String> orders = app.memberMap("orders");
            IntStream.range(0, ENTRIES).forEach(i -> orders.put(i, "order " + i));
            long read = IntStream.range(0, ENTRIES)
                    .filter(i -> orders.get(i) != null)
                    .count();
            out.printf("the lite member reads back %,d entries; map size %,d", read, orders.size());
            Expect.that(read == ENTRIES, "the lite member reads what it wrote");

            out.step("the data lives on the data members only");
            ClusterInfo info = DemoCluster.awaitRedundancy(app, Redundancy.SAFE);
            out.println(info);
            MemberInfo lite = info.members().stream()
                    .filter(m -> m.member().lite())
                    .findFirst()
                    .orElseThrow();
            Expect.that(lite.primaries() == 0 && lite.backups() == 0, "the lite member holds no partition");

            out.step("the lite member leaves: no partition moves");
            List<PartitionInfo> placementBefore = data1.info().partitions();
            app.shutdown();
            cluster.awaitMembers(2, data1, data2);
            List<PartitionInfo> placementAfter = data1.info().partitions();
            out.println("partition placement before and after: "
                    + (placementBefore.equals(placementAfter) ? "identical" : "changed"));
            Expect.that(placementBefore.equals(placementAfter), "a lite member's departure moves no data");
            out.printf(
                    "%,d entries still on the data members",
                    data1.memberMap("orders").size());
        }
    }
}
