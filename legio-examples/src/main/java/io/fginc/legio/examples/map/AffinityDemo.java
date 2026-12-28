package io.fginc.legio.examples.map;

import io.fginc.legio.AffinityKey;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.HashSet;
import java.util.Set;

/**
 * Affinity keys: related entries of several maps placed in the same partition, so that code
 * running on one member finds them all in its own memory.
 *
 * <p>What you should see: a customer and its five orders on the same member, whichever node is
 * asked; a task sent to the customer's owner that totals the orders without a single remote read;
 * the five orders processed in one request; after a node leaves, the customer and its orders moved
 * together.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=affinity}.
 */
public final class AffinityDemo {

    /**
     * The key of an order: implementing {@link AffinityKey} places it with its customer. The key
     * itself stays the whole record: two orders of one customer are two entries.
     */
    public record OrderKey(String orderId, String customerId) implements AffinityKey {
        @Override
        public Object affinityKey() {
            return customerId; // the same bytes as the customers map's key: the same partition
        }
    }

    private AffinityDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("affinity");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode node1 = cluster.start(0);
            LegioNode node2 = cluster.start(1);
            LegioNode node3 = cluster.start(2);
            cluster.awaitMembers(3, node1, node2, node3);
            DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);
            LegioMap<String, String> customers = node1.memberMap("customers");
            LegioMap<OrderKey, Integer> orders = node2.memberMap("orders");

            out.step("Customers keyed by id, orders keyed by OrderKey(orderId, customerId)");
            Set<OrderKey> ordersOfC7 = new HashSet<>();
            for (int c = 0; c < 20; c++) {
                customers.put("C-" + c, "customer " + c);
                for (int o = 1; o <= 5; o++) {
                    OrderKey key = new OrderKey("O-" + c + "-" + o, "C-" + c);
                    orders.put(key, 10 * o); // amounts 10, 20, 30, 40, 50: 150 per customer
                    if (c == 7) ordersOfC7.add(key);
                }
            }
            Member owner = customers.ownerOf("C-7").orElseThrow();
            out.printf("C-7 is in partition %d, primary %s", customers.partitionOf("C-7"), owner.address());
            for (OrderKey key : ordersOfC7.stream()
                    .sorted(java.util.Comparator.comparing(OrderKey::orderId))
                    .toList()) {
                out.printf(
                        "  %s: partition %d, primary %s",
                        key.orderId(),
                        orders.partitionOf(key),
                        orders.ownerOf(key).orElseThrow().address());
                Expect.that(
                        orders.partitionOf(key) == customers.partitionOf("C-7"),
                        "an order shares its customer's partition");
            }

            out.step("A task on the customer's owner totals its orders from local memory");
            int total = node3.executor()
                    .<Integer>submitToKeyOwner("customers", "C-7", ctx -> {
                        LegioMap<OrderKey, Integer> local = ctx.map("orders");
                        // localKeySet reads this member's memory; get on a key it owns needs no network
                        return local.localKeySet().stream()
                                .filter(k -> k.customerId().equals("C-7"))
                                .mapToInt(local::get)
                                .sum();
                    })
                    .join();
            out.printf("total of C-7's orders, computed on %s: %d", owner.address(), total);
            Expect.that(total == 150, "the five orders were all local to the task");

            out.step("The five orders of C-7 in one call: one member, one request");
            var discounted = orders.executeOnKeys(ordersOfC7, entry -> {
                entry.setValue(entry.value() - 1);
                return entry.value();
            });
            out.printf("discounted amounts: %s", new java.util.TreeSet<>(discounted.values()));
            Expect.that(discounted.size() == 5, "five orders processed");

            out.step("A node leaves: partitions move whole, customers and orders together");
            node3.shutdown();
            cluster.awaitMembers(2, node1, node2);
            DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);
            LegioMap<String, String> customersNow = node1.memberMap("customers");
            LegioMap<OrderKey, Integer> ordersNow = node1.memberMap("orders");
            Member ownerNow = customersNow.ownerOf("C-7").orElseThrow();
            boolean together = true;
            for (int c = 0; c < 20; c++) {
                Member customerOwner = customersNow.ownerOf("C-" + c).orElseThrow();
                for (int o = 1; o <= 5; o++) {
                    together &= ordersNow
                            .ownerOf(new OrderKey("O-" + c + "-" + o, "C-" + c))
                            .orElseThrow()
                            .equals(customerOwner);
                }
            }
            out.printf("C-7 now on %s; every order still with its customer: %s", ownerNow.address(), together);
            Expect.that(together, "orders followed their customers");
            Expect.that(ordersNow.size() == 100, "no order lost");
        }
    }
}
