package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.AffinityKey;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.Member;
import io.fginc.legio.Redundancy;
import io.fginc.legio.spi.KeyProvider;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * Keys with an affinity on simulated nodes, over many seeds: the orders of a customer stay on the
 * member holding the customer while members crash, leave and join, in plain maps and between
 * encrypted ones.
 */
class SimulatedAffinityTest {

    private static final int CUSTOMERS = 30;
    private static final int ORDERS = 4;

    /** An order, placed with its customer. */
    record OrderKey(String orderId, String customerId) implements AffinityKey {
        @Override
        public Object affinityKey() {
            return customerId;
        }
    }

    @Test
    void aSeedReplaysTheSameRun() {
        long first = Seeds.runOne(57, UnaryOperator.identity(), SimulatedAffinityTest::ordersFollowTheirCustomer);
        long again = Seeds.runOne(57, UnaryOperator.identity(), SimulatedAffinityTest::ordersFollowTheirCustomer);
        assertEquals(first, again, "same seed, same steps");
    }

    @Test
    void ordersStayWithTheirCustomerWhileMembersCrashAndJoin() {
        Seeds.check(SimulatedAffinityTest::ordersFollowTheirCustomer);
    }

    @Test
    void encryptedMapsKeepTheirAffinityBetweenThemAcrossACrash() {
        Seeds.check(SimulatedAffinityTest::encrypted, sim -> {
            List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start());
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            LegioMap<OrderKey, Integer> orders = nodes.getFirst().map("orders");
            LegioMap<OrderKey, String> invoices = nodes.get(1).map("invoices");
            write(orders, invoices);
            assertSamePlacement(orders, invoices);

            nodes.getLast().crash();
            sim.awaitMembers(2, nodes.getFirst(), nodes.get(1));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            assertSamePlacement(orders, invoices);
            for (int c = 0; c < CUSTOMERS; c++) {
                for (int o = 0; o < ORDERS; o++) {
                    OrderKey key = new OrderKey("O-" + c + "-" + o, "C-" + c);
                    assertEquals(c * 10 + o, orders.get(key));
                    assertEquals("invoice of " + key.orderId(), invoices.get(key));
                }
            }
        });
    }

    private static void ordersFollowTheirCustomer(Simulation sim) {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
        LegioMap<String, String> customers = a.map("customers");
        LegioMap<OrderKey, Integer> orders = b.map("orders");
        for (int i = 0; i < CUSTOMERS; i++) {
            customers.put("C-" + i, "customer " + i);
        }
        LegioMap<OrderKey, String> invoices = c.map("invoices");
        write(orders, invoices);
        assertCoLocated(List.of(a, b, c));
        assertTaskSeesOrdersLocally(sim, a);

        // A member crashes at an instant drawn from the seed, another one joins.
        sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 500)));
        c.crash();
        SimNode d = sim.start();
        sim.awaitMembers(3, a, b, d);
        SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
        assertCoLocated(List.of(a, b, d));
        assertEquals(CUSTOMERS * ORDERS, orders.size());
        assertTaskSeesOrdersLocally(sim, d);

        // A member leaves cleanly: its partitions, customers and orders alike, move together.
        b.shutdown();
        sim.awaitMembers(2, a, d);
        SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
        assertCoLocated(List.of(a, d));
        assertEquals(CUSTOMERS * ORDERS, a.map("orders").size());
    }

    private static void write(LegioMap<OrderKey, Integer> orders, LegioMap<OrderKey, String> invoices) {
        for (int c = 0; c < CUSTOMERS; c++) {
            for (int o = 0; o < ORDERS; o++) {
                OrderKey key = new OrderKey("O-" + c + "-" + o, "C-" + c);
                orders.put(key, c * 10 + o);
                invoices.put(key, "invoice of " + key.orderId());
            }
        }
    }

    /** Each member holds, as primary, every order and invoice of the customers it holds, and only those. */
    private static void assertCoLocated(List<SimNode> nodes) {
        Map<String, Member> customerOwner = new HashMap<>();
        Map<OrderKey, Member> orderOwner = new HashMap<>();
        Map<OrderKey, Member> invoiceOwner = new HashMap<>();
        for (SimNode node : nodes) {
            node.<String, String>map("customers").localKeySet().forEach(k -> customerOwner.put(k, node.member()));
            node.<OrderKey, Integer>map("orders").localKeySet().forEach(k -> orderOwner.put(k, node.member()));
            node.<OrderKey, String>map("invoices").localKeySet().forEach(k -> invoiceOwner.put(k, node.member()));
        }
        assertEquals(CUSTOMERS, customerOwner.size());
        assertEquals(CUSTOMERS * ORDERS, orderOwner.size());
        assertEquals(CUSTOMERS * ORDERS, invoiceOwner.size());
        LegioMap<String, String> customers = nodes.getFirst().map("customers");
        LegioMap<OrderKey, Integer> orders = nodes.getLast().map("orders");
        orderOwner.forEach((order, owner) -> {
            assertEquals(customerOwner.get(order.customerId()), owner, order + " is held with its customer");
            assertEquals(owner, invoiceOwner.get(order), order + " is held with its invoice");
            assertEquals(customers.partitionOf(order.customerId()), orders.partitionOf(order));
            assertEquals(owner, orders.ownerOf(order).orElseThrow());
        });
        Set<Member> holders = Set.copyOf(customerOwner.values());
        assertTrue(holders.size() > 1, "the customers are spread over the members: " + holders);
    }

    /** A task sent to a customer's owner finds the customer's orders in its own member's memory. */
    private static void assertTaskSeesOrdersLocally(Simulation sim, SimNode caller) {
        for (int c = 0; c < CUSTOMERS; c += 7) {
            String customer = "C-" + c;
            int local = sim.result(
                    caller.executor()
                            .<Integer>submitToKeyOwner(
                                    "customers",
                                    customer,
                                    ctx -> (int) ctx.<OrderKey, Integer>map("orders").localKeySet().stream()
                                            .filter(k -> k.customerId().equals(customer))
                                            .count()),
                    Duration.ofMinutes(1));
            assertEquals(ORDERS, local, customer);
        }
    }

    private static void assertSamePlacement(LegioMap<OrderKey, Integer> orders, LegioMap<OrderKey, String> invoices) {
        Map<String, Set<Integer>> partitions = new HashMap<>();
        for (int c = 0; c < CUSTOMERS; c++) {
            for (int o = 0; o < ORDERS; o++) {
                OrderKey key = new OrderKey("O-" + c + "-" + o, "C-" + c);
                assertEquals(orders.partitionOf(key), invoices.partitionOf(key));
                assertEquals(orders.ownerOf(key), invoices.ownerOf(key));
                partitions
                        .computeIfAbsent(key.customerId(), k -> new java.util.HashSet<>())
                        .add(orders.partitionOf(key));
            }
        }
        assertTrue(partitions.values().stream().allMatch(p -> p.size() == 1), "one partition per customer");
        assertTrue(
                partitions.values().stream()
                                .flatMap(Set::stream)
                                .collect(Collectors.toSet())
                                .size()
                        > CUSTOMERS / 2,
                "customers spread over partitions");
    }

    private static Simulation.Builder encrypted(Simulation.Builder sim) {
        Random random = new Random(57);
        byte[] key = new byte[KeyProvider.KEY_BYTES];
        byte[] hmac = new byte[KeyProvider.KEY_BYTES];
        random.nextBytes(key);
        random.nextBytes(hmac);
        KeyProvider keys =
                KeyProvider.builder().key("k1", key).current("k1").hmacKey(hmac).build();
        UnaryOperator<LegioConfig.Builder> nodes = c -> c.keyProvider(keys)
                .map("orders", MapConfig.builder().encrypted(true).build())
                .map("invoices", MapConfig.builder().encrypted(true).build());
        return sim.nodes(nodes);
    }
}
