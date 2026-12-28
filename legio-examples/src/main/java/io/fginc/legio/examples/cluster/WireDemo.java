package io.fginc.legio.examples.cluster;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;

/** Relier deux générations du protocole TCP. Run with {@code ./gradlew :legio-examples:run -Pdemo=wire}. */
public final class WireDemo {
    private WireDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("wire");
    }

    public static void run(DemoOutput out) throws Exception {

        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            // Pin one endpoint to the legacy wire format. Leave the other on automatic negotiation.
            LegioNode old = cluster.start(0, c -> c.protocolVersion(1));
            LegioNode current = cluster.start(1);
            cluster.awaitMembers(2, old, current);
            DemoCluster.awaitRedundancy(current, Redundancy.SAFE);
            for (int i = 0; i < 100; i++) {
                old.memberMap("orders").put(i, "v1");
                Expect.that("v1".equals(current.memberMap("orders").get(i)), "old to new");
                current.memberMap("orders").put(i, "v2");
                Expect.that("v2".equals(old.memberMap("orders").get(i)), "new to old");
            }
            out.step("100 keys exchanged both ways");
        }
    }
}
