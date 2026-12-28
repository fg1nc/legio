package io.fginc.legio.examples.cluster;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.time.Duration;

/** Réserver les partitions pendant un redémarrage. Run with {@code ./gradlew :legio-examples:run -Pdemo=baseline}. */
public final class BaselineDemo {
    private BaselineDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("baseline");
    }

    public static void run(DemoOutput out) throws Exception {

        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            // Use a stable pod name and the same delay on every member.
            Duration delay = Duration.ofSeconds(30);
            LegioNode a = cluster.start(0, c -> c.baselineDelay(delay));
            cluster.start(1, c -> c.baselineDelay(delay));
            LegioNode last = cluster.start(2, c -> c.baselineDelay(delay).nodeId("pod-2"));
            cluster.awaitMembers(3, a, last);
            DemoCluster.awaitRedundancy(a, Redundancy.SAFE);
            var before = a.info().partitions();
            last.shutdown();
            Await.until("reservation", () -> a.info().reservedMembers().contains("pod-2"));
            out.step("Reserved " + a.info().reservedMembers());
            LegioNode back = cluster.start(2, c -> c.baselineDelay(delay).nodeId("pod-2"));
            cluster.awaitMembers(3, a, back);
            DemoCluster.awaitRedundancy(a, Redundancy.SAFE);
            var after = a.info().partitions();
            Expect.that(
                    before.stream()
                            .allMatch(p -> p.replicas().equals(after.get(p.id()).replicas())),
                    "placement restored");
            out.step("Same owners, all copies active");
        }
    }
}
