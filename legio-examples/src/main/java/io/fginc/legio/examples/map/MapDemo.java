package io.fginc.legio.examples.map;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

/**
 * The distributed map. A {@link LegioMap} is a {@code java.util.concurrent.ConcurrentMap}: what one
 * node writes, every node reads, and the atomic operations ({@code putIfAbsent}, {@code compute},
 * {@code merge}...) stay atomic across nodes. Values are plain Java objects: here records and an enum.
 *
 * <p>What you should see: the order written on node 1 read on node 2; {@code putIfAbsent} keeping
 * the first value; {@code compute} changing an order in place; 400 concurrent {@code merge} calls
 * from two nodes counting exactly 400.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=map}.
 */
public final class MapDemo {

    /** A value: any record of serializable components travels in Legio's compact format. */
    record Order(String id, String customer, LocalDate date, BigDecimal amount, Status status, List<String> lines) {

        Order withStatus(Status next) {
            return new Order(id, customer, date, amount, next, lines);
        }
    }

    enum Status {
        OPEN,
        SHIPPED
    }

    private MapDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("map");
    }

    public static void run(DemoOutput out) throws Exception {
        // Two nodes of one cluster, in this JVM. In an application, LegioNode.start() on each machine does it.
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 = cluster.start(0);
            LegioNode node2 = cluster.start(1);
            cluster.awaitMembers(2, node1, node2);
            out.println("Cluster of 2 nodes: " + node1.members());

            // The same map, seen from both nodes: legio.memberMap(name) on any node of the cluster.
            Map<String, Order> ordersOn1 = node1.memberMap("orders");
            Map<String, Order> ordersOn2 = node2.memberMap("orders");

            out.step("put on node 1, get on node 2");
            Order order = new Order(
                    "A-42",
                    "Claire Fontaine",
                    LocalDate.of(2026, 12, 18),
                    new BigDecimal("129.90"),
                    Status.OPEN,
                    List.of("2 x bolt M8", "1 x drill"));
            ordersOn1.put(order.id(), order);
            Order read = ordersOn2.get("A-42");
            out.println("node 2 reads A-42: " + read);
            Expect.that(order.equals(read), "node 2 reads the order node 1 wrote");

            out.step("putIfAbsent: the first value stays");
            Order other = new Order("A-42", "Someone Else", order.date(), BigDecimal.ONE, Status.OPEN, List.of());
            Order kept = ordersOn2.putIfAbsent("A-42", other);
            out.println("putIfAbsent(A-42) on node 2 returns the current value: " + kept.customer());
            Expect.that(kept.equals(order), "putIfAbsent keeps the first value");

            out.step("compute: change an order in place, atomically on the node that owns the key");
            Order shipped = ordersOn2.compute("A-42", (id, current) -> current.withStatus(Status.SHIPPED));
            out.println("node 2 ships A-42, node 1 reads status "
                    + ordersOn1.get("A-42").status());
            Expect.that(ordersOn1.get("A-42").equals(shipped), "node 1 sees the computed value");

            out.step("merge: 2 nodes x 200 concurrent increments of the same counters");
            LegioMap<String, Integer> visits = node1.memberMap("visits");
            List<String> cities = List.of("Paris", "Lyon", "Nantes", "Lille");
            CompletableFuture<?>[] writers = List.of(node1, node2).stream()
                    .map(node -> CompletableFuture.runAsync(() -> {
                        Map<String, Integer> counters = node.memberMap("visits");
                        IntStream.range(0, 200)
                                .forEach(i -> counters.merge(cities.get(i % cities.size()), 1, Integer::sum));
                    }))
                    .toArray(CompletableFuture[]::new);
            CompletableFuture.allOf(writers).join();
            Map<String, Integer> counted = new TreeMap<>(visits);
            int total = counted.values().stream().mapToInt(Integer::intValue).sum();
            out.println("visits: " + counted + ", total " + total + " (no increment lost)");
            Expect.that(total == 400, "400 merges count 400");

            out.step("the map is a java.util.Map: size, iteration, copy");
            IntStream.rangeClosed(1, 5)
                    .forEach(i -> ordersOn1.put(
                            "B-" + i,
                            new Order(
                                    "B-" + i,
                                    "Customer " + i,
                                    LocalDate.of(2026, 12, i),
                                    BigDecimal.valueOf(10L * i),
                                    Status.OPEN,
                                    List.of())));
            out.println("node 2 counts " + ordersOn2.size() + " orders: " + new TreeMap<>(ordersOn2).keySet());
            Expect.that(ordersOn2.size() == 6, "6 orders on node 2");
        }
    }
}
