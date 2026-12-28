package io.fginc.legio.examples.cluster;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;

/**
 * A network cut splits five nodes 2 | 3; both sides keep writing; the network comes back and no
 * acknowledged write is lost.
 *
 * <p>During the cut, each side declares the other dead and goes on alone, with its own primaries.
 * After the heal, the nodes that held a partition hand their copy to its owners, and drop it only
 * once every owner has it; the owners merge the copies entry by entry, the latest write winning
 * (hybrid logical clock).
 *
 * <p>The cut needs a network the demo controls: {@link LocalNetwork} is a small in-JVM network built
 * on Legio's public transport and discovery interfaces ({@code io.fginc.legio.spi}).
 *
 * <p>What you should see: 2 and 3 members seen on each side during the cut; after the heal, 300
 * entries (100 written on each side only, 100 written on both), and the value of the later write
 * (the 3-node side) for the keys written on both sides.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=split-heal}.
 */
public final class SplitHealDemo {

    private static final int KEYS = 100;

    private SplitHealDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("split-heal");
    }

    public static void run(DemoOutput out) throws Exception {
        LocalNetwork network = new LocalNetwork();
        String cluster = "split-demo-" + UUID.randomUUID();
        List<String> hosts = List.of("n1", "n2", "n3", "n4", "n5");
        List<LegioNode> nodes = new ArrayList<>();
        try {
            for (String host : hosts) {
                nodes.add(LegioNode.start(config(network, cluster, host)));
            }
            Await.until(
                    "5 members", () -> nodes.stream().allMatch(n -> n.members().size() == 5));
            DemoCluster.awaitRedundancy(nodes.getFirst(), Redundancy.SAFE);

            out.step("cut the network: n1 n2 | n3 n4 n5");
            List<LegioNode> small = nodes.subList(0, 2);
            List<LegioNode> large = nodes.subList(2, 5);
            network.split(hosts.subList(0, 2), hosts.subList(2, 5));
            Await.until(
                    "each side alone",
                    () -> small.stream().allMatch(n -> n.members().size() == 2)
                            && large.stream().allMatch(n -> n.members().size() == 3));
            out.printf(
                    "n1 sees %d members, n3 sees %d",
                    small.getFirst().members().size(),
                    large.getFirst().members().size());

            out.step("both sides write: their own keys, then the same keys, the 3-node side last");
            Map<String, String> left = small.getFirst().memberMap("orders");
            Map<String, String> right = large.getFirst().memberMap("orders");
            for (int i = 0; i < KEYS; i++) {
                left.put("left-" + i, "L" + i);
                right.put("right-" + i, "R" + i);
                left.put("shared-" + i, "from the 2-node side");
            }
            long leftDone = System.currentTimeMillis();
            Await.until("the clock moves on", () -> System.currentTimeMillis() > leftDone);
            for (int i = 0; i < KEYS; i++) {
                right.put("shared-" + i, "from the 3-node side");
            }

            out.step("heal the network");
            network.heal();
            Await.until(
                    "5 members again",
                    () -> nodes.stream().allMatch(n -> n.members().size() == 5));
            Map<String, String> anywhere = nodes.get(4).memberMap("orders");
            Await.until(
                    "every write on n5",
                    () -> IntStream.range(0, KEYS)
                            .allMatch(i -> ("L" + i).equals(anywhere.get("left-" + i))
                                    && ("R" + i).equals(anywhere.get("right-" + i))
                                    && "from the 3-node side".equals(anywhere.get("shared-" + i))));
            DemoCluster.awaitRedundancy(nodes.getFirst(), Redundancy.SAFE);
            out.printf("n5 reads %d entries; shared-0 = %s", anywhere.size(), anywhere.get("shared-0"));
            Expect.that(anywhere.size() == 3 * KEYS, "no write lost across the cut");
        } finally {
            nodes.forEach(LegioNode::shutdown);
        }
    }

    private static LegioConfig config(LocalNetwork network, String cluster, String host) {
        return LegioConfig.builder()
                .clusterName(cluster)
                .publicAddress(host)
                .persistIdentity(false)
                .multicast(false)
                .banner(false)
                .transportFactory(network.transport(host))
                .discovery(network.discovery())
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(500))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofSeconds(1))
                .build();
    }
}
