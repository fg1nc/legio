package io.fginc.legio.examples.cluster;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.spi.ConflictResolver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

/**
 * Conflict resolvers: shopping carts written on both sides of a network cut keep every item after
 * the heal, where the default keeps only the latest cart.
 *
 * <p>Two maps, the same writes. {@code carts} has a resolver that merges two copies of a cart into
 * their union ({@link ConflictResolver#merging}); {@code carts-latest} has none: the latest write
 * wins, as for every map by default. The resolver is one line of map configuration, the same on
 * every node. It must be a join (associative, idempotent) for the copies to converge: a union is.
 *
 * <p>What you should see: during the cut, n1 reads its cart with the book only and n3 with the pen
 * and the pencil; after the heal, {@code carts} holds book, pen and pencil on every node, {@code carts-latest}
 * only the latest cart (pen, pencil).
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=conflicts}.
 */
public final class ConflictResolverDemo {

    private ConflictResolverDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("conflicts");
    }

    public static void run(DemoOutput out) throws Exception {
        LocalNetwork network = new LocalNetwork();
        String cluster = "conflicts-demo-" + UUID.randomUUID();
        List<String> hosts = List.of("n1", "n2", "n3", "n4");
        List<LegioNode> nodes = new ArrayList<>();
        try {
            for (String host : hosts) {
                nodes.add(LegioNode.start(config(network, cluster, host)));
            }
            Await.until(
                    "4 members", () -> nodes.stream().allMatch(n -> n.members().size() == 4));
            DemoCluster.awaitRedundancy(nodes.getFirst(), Redundancy.SAFE);

            out.step("cut the network: n1 n2 | n3 n4");
            network.split(hosts.subList(0, 2), hosts.subList(2, 4));
            Await.until(
                    "each side alone",
                    () -> nodes.stream().allMatch(n -> n.members().size() == 2));

            out.step("each side fills the same cart, without protection: both sides accept");
            for (String map : List.of("carts", "carts-latest")) {
                add(nodes.getFirst().memberMap(map), "book");
                long before = System.currentTimeMillis();
                Await.until("the clock moves on", () -> System.currentTimeMillis() > before);
                add(nodes.get(2).memberMap(map), "pen");
                add(nodes.get(2).memberMap(map), "pencil");
            }
            out.printf(
                    "during the cut: n1 reads %s, n3 reads %s",
                    nodes.getFirst().memberMap("carts").get("alice"),
                    nodes.get(2).memberMap("carts").get("alice"));

            out.step("heal the network: the copies meet");
            network.heal();
            Await.until(
                    "4 members again",
                    () -> nodes.stream().allMatch(n -> n.members().size() == 4));
            Set<String> everything = new TreeSet<>(List.of("book", "pen", "pencil"));
            Await.until(
                    "every node reads the merged cart",
                    () -> nodes.stream()
                            .allMatch(
                                    n -> everything.equals(n.memberMap("carts").get("alice"))));
            Set<String> latest = new TreeSet<>(List.of("pen", "pencil"));
            Await.until(
                    "every node reads the latest cart",
                    () -> nodes.stream()
                            .allMatch(n ->
                                    latest.equals(n.memberMap("carts-latest").get("alice"))));
            for (LegioNode n : nodes) {
                out.printf(
                        "%s reads carts = %s, carts-latest = %s",
                        n.localMember().address().host(),
                        n.memberMap("carts").get("alice"),
                        n.memberMap("carts-latest").get("alice"));
            }
            Expect.that(
                    everything.equals(nodes.get(1).memberMap("carts").get("alice")),
                    "the resolver keeps the items of both sides");
            Expect.that(
                    latest.equals(nodes.get(1).memberMap("carts-latest").get("alice")),
                    "without resolver, the latest cart wins and the book is lost");
        } finally {
            nodes.forEach(LegioNode::shutdown);
        }
    }

    /** Adds an item to alice's cart, as read on this side. */
    private static void add(LegioMap<String, Set<String>> carts, String item) {
        Set<String> cart = new TreeSet<>(carts.getOrDefault("alice", Set.of()));
        cart.add(item);
        carts.put("alice", cart);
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
                .antiEntropyInterval(Duration.ofSeconds(1))
                // the resolver: two copies of a cart merge into the union of their items
                .map("carts", MapConfig.builder().conflictResolver(union()).build())
                .build();
    }

    private static ConflictResolver<String, Set<String>> union() {
        return ConflictResolver.merging((a, b) -> {
            Set<String> all = new TreeSet<>(a);
            all.addAll(b);
            return all;
        });
    }
}
