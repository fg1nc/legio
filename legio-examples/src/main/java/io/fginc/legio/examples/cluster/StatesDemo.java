package io.fginc.legio.examples.cluster;

import io.fginc.legio.ClusterState;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.List;

/** Geler le placement puis passer en lecture seule. Run with {@code ./gradlew :legio-examples:run -Pdemo=states}. */
public final class StatesDemo {
    private StatesDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("states");
    }

    public static void run(DemoOutput out) throws Exception {

        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode a = cluster.start(0);
            LegioNode b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            // Wait for the other member before relying on the new policy.
            for (ClusterState state : List.of(ClusterState.FROZEN, ClusterState.PASSIVE, ClusterState.ACTIVE)) {
                a.setClusterState(state);
                Await.until("policy", () -> b.clusterState() == state);
                out.step("Cluster " + state);
                if (state == ClusterState.PASSIVE) {
                    boolean refused = false;
                    try {
                        b.memberMap("orders").put("k", "bad");
                    } catch (LegioException expected) {
                        refused = expected.getMessage().contains("PASSIVE");
                    }
                    Expect.that(refused && "FROZEN".equals(b.memberMap("orders").get("k")), "read only");
                } else b.memberMap("orders").put("k", state.name());
            }
        }
    }
}
