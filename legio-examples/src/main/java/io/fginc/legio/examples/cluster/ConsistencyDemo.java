package io.fginc.legio.examples.cluster;

import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;

/** Three copies configured: two nodes satisfy QUORUM, then a third makes ALL possible. */
public final class ConsistencyDemo {
    private ConsistencyDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("consistency");
    }

    public static void run(DemoOutput out) {
        try (var cluster = DemoCluster.withSlots(3)) {
            var first = cluster.start(0, b -> b.backupCount(2));
            var second = cluster.start(1, b -> b.backupCount(2));
            cluster.awaitMembers(2, first, second);
            var map = first.<String, String>memberMap("orders");
            out.step("Two members can acknowledge a majority of three copies");
            map.withConsistency(Consistency.QUORUM).set("order", "paid");
            Expect.that("paid".equals(map.withConsistency(Consistency.ONE).get("order")), "primary holds the order");
            boolean refused = false;
            try {
                map.withConsistency(Consistency.ALL).get("order");
            } catch (LegioException e) {
                refused = e.getMessage().contains("requires 3");
            }
            Expect.that(refused, "ALL needs the missing third member");
            out.step("The third member joins and catches up");
            var third = cluster.start(2, b -> b.backupCount(2));
            cluster.awaitMembers(3, first, second, third);
            DemoCluster.awaitRedundancy(first, Redundancy.SAFE);
            var all = third.<String, String>memberMap("orders").withConsistency(Consistency.ALL);
            Expect.that("paid".equals(all.get("order")), "all replicas answered");
            all.set("order", "shipped");
            out.printf("ALL: %s", all.get("order"));
        }
    }
}
