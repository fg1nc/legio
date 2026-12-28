package io.fginc.legio.examples.cluster;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.QuorumException;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Split-brain protection: the map {@code orders} needs 3 of the 5 data members, so after a 2 | 3
 * network cut only the 3-node side accepts its writes; the 2-node side refuses them with a {@link
 * QuorumException} and keeps reading. The map {@code cart} has no protection: both sides write it,
 * and the heal keeps the later write of each key.
 *
 * <p>The setting is one line of map configuration, the same on every node:
 * {@code MapConfig.builder().minClusterSize(3)}. A member counts the data members in its own member
 * list; it notices the cut once it has declared the other side dead (the suspicion timeout, shortened
 * here). The cut needs a network the demo controls: {@link LocalNetwork}.
 *
 * <p>What you should see: on n1, {@code hasQuorum} false and {@code put} refused ("sees 2 data
 * members, the map needs 3"), {@code get} still answering; n3 writes; after the heal, every node
 * reads n3's value of {@code orders}, nothing of what n1 tried to write, and n1 writes again.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=split-brain}.
 */
public final class SplitBrainDemo {

    private SplitBrainDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("split-brain");
    }

    public static void run(DemoOutput out) throws Exception {
        LocalNetwork network = new LocalNetwork();
        String cluster = "split-brain-demo-" + UUID.randomUUID();
        List<String> hosts = List.of("n1", "n2", "n3", "n4", "n5");
        List<LegioNode> nodes = new ArrayList<>();
        try {
            for (String host : hosts) {
                nodes.add(LegioNode.start(config(network, cluster, host)));
            }
            Await.until(
                    "5 members", () -> nodes.stream().allMatch(n -> n.members().size() == 5));
            DemoCluster.awaitRedundancy(nodes.getFirst(), Redundancy.SAFE);
            nodes.getFirst().<String, String>memberMap("orders").put("order-1", "created");
            out.printf(
                    "orders: order-1 = created; quorum on n1: %s",
                    nodes.getFirst().memberMap("orders").hasQuorum());

            out.step("cut the network: n1 n2 | n3 n4 n5");
            network.split(hosts.subList(0, 2), hosts.subList(2, 5));
            Await.until(
                    "each side alone",
                    () -> nodes.subList(0, 2).stream().allMatch(n -> n.members().size() == 2)
                            && nodes.subList(2, 5).stream()
                                    .allMatch(n -> n.members().size() == 3));
            LegioMap<String, String> onSmall = nodes.getFirst().memberMap("orders");
            LegioMap<String, String> onLarge = nodes.get(2).memberMap("orders");
            out.printf("quorum of orders: n1 %s, n3 %s", onSmall.hasQuorum(), onLarge.hasQuorum());
            Expect.that(!onSmall.hasQuorum() && onLarge.hasQuorum(), "only the 3-node side has the quorum");

            out.step("the 2-node side tries to write orders, then reads it");
            boolean refused;
            try {
                onSmall.put("order-1", "cancelled on n1");
                refused = false;
            } catch (QuorumException e) {
                out.printf("n1 refused: %s", e.getMessage());
                refused = true;
            }
            Expect.that(refused, "the 2-node side refuses the write");
            out.printf("n1 still reads order-1 = %s", onSmall.get("order-1"));

            out.step("the 3-node side writes orders; both sides write the unprotected cart");
            onLarge.put("order-1", "shipped");
            nodes.getFirst().<String, String>memberMap("cart").put("item", "from n1");
            long smallDone = System.currentTimeMillis();
            Await.until("the clock moves on", () -> System.currentTimeMillis() > smallDone);
            nodes.get(2).<String, String>memberMap("cart").put("item", "from n3");

            out.step("heal the network");
            network.heal();
            Await.until(
                    "5 members again",
                    () -> nodes.stream().allMatch(n -> n.members().size() == 5));
            Await.until(
                    "every node reads n3's writes",
                    () -> nodes.stream()
                            .allMatch(n -> "shipped"
                                            .equals(n.<String, String>memberMap("orders")
                                                    .get("order-1"))
                                    && "from n3"
                                            .equals(n.<String, String>memberMap("cart")
                                                    .get("item"))));
            out.printf(
                    "n1 reads order-1 = %s, cart item = %s",
                    onSmall.get("order-1"), nodes.getFirst().memberMap("cart").get("item"));
            Expect.that(onSmall.hasQuorum(), "the quorum is back on n1");
            onSmall.put("order-2", "created on n1");
            out.printf("n1 writes again: order-2 = %s", onLarge.get("order-2"));
            Expect.that("created on n1".equals(onLarge.get("order-2")), "n1 writes again after the heal");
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
                // the protection: orders needs 3 data members, a strict majority of 5
                .map("orders", MapConfig.builder().minClusterSize(3).build())
                .build();
    }
}
