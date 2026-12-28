package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TestPorts;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A scripted session on three data members and a lite member: fill on one node, then map/reduce,
 * key-owner and broadcast commands from the others, checked against values computed here from the
 * map itself.
 */
class ComputeCommandsTest {

    private static final int ORDERS = 6_000;
    private static final CountDownLatch RUNNING = new CountDownLatch(1);
    private static final CountDownLatch RELEASE = new CountDownLatch(1);

    @Test
    void closingSubmitterDoesNotInterruptServerBroadcast() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = "submit-" + UUID.randomUUID();
        LegioNode server = start(cluster, false, ports[0], ports);
        var options = ConsoleOptions.parse(List.of(), Map.of());
        LegioNode console = LegioNode.start(options.config(Map.of(
                "LEGIO_CLUSTER_NAME", cluster,
                "LEGIO_BIND_ADDRESS", "127.0.0.1",
                "LEGIO_PUBLIC_ADDRESS", "127.0.0.1",
                "LEGIO_PORT", Integer.toString(ports[1]),
                "LEGIO_PERSIST_IDENTITY", "false",
                "LEGIO_MULTICAST", "false",
                "LEGIO_SEEDS", "127.0.0.1:" + ports[0])));
        started.add(console);
        await(() -> started.stream()
                .allMatch(l -> l.isReady()
                        && l.members().size() == 2
                        && l.serviceDirectory()
                                        .targets(io.fginc.legio.dataset.api.Datasets.SERVICE)
                                        .size()
                                == 1));

        // Finish before the five-second status probe can recover a missing result.
        assertEquals(
                server.localMember().uuid(),
                console.executor().submit(ctx -> ctx.member().uuid()).get(4, TimeUnit.SECONDS));
        assertEquals(
                100L,
                io.fginc.legio.dataset.api.Datasets.on(console).range(0, 100, 4).count());
        var rejected = server.executor().submitToMember(console.localMember(), ctx -> 1);
        var failure = assertThrows(ExecutionException.class, () -> rejected.get(5, TimeUnit.SECONDS));
        assertTrue(failure.getCause().getMessage().contains("not a compute worker"));

        var results = server.executor().broadcast(ctx -> {
            RUNNING.countDown();
            return RELEASE.await(15, TimeUnit.SECONDS);
        });
        try {
            assertEquals(Set.of(server.localMember()), results.keySet());
            assertTrue(RUNNING.await(5, TimeUnit.SECONDS));
            console.shutdown();
            started.remove(console);
        } finally {
            RELEASE.countDown();
        }
        assertTrue(results.get(server.localMember()).get(10, TimeUnit.SECONDS));
    }

    private final List<LegioNode> started = new ArrayList<>();

    @AfterEach
    void stop() {
        started.forEach(LegioNode::shutdown);
    }

    @Test
    void scriptedSessionOnThreeDataMembersAndALiteMember() {
        int[] ports = TestPorts.free(4);
        String cluster = "demo-" + UUID.randomUUID();
        LegioNode a = start(cluster, false, ports[0], ports);
        LegioNode b = start(cluster, false, ports[1], ports);
        LegioNode c = start(cluster, false, ports[2], ports);
        LegioNode lite = start(cluster, true, ports[3], ports);
        List<LegioNode> data = List.of(a, b, c);
        await(() -> started.stream()
                .allMatch(l -> l.isReady()
                        && l.members().size() == 4
                        && l.serviceDirectory()
                                        .targets(io.fginc.legio.ClusterExecutor.SERVICE)
                                        .size()
                                == 3));

        Captured onA = new Captured();
        Captured onLite = new Captured();
        ConsoleShell commandsA = onA.compute(a);
        ConsoleShell commandsLite = onLite.compute(lite);

        // fill: the orders are in the map, and they vary.
        commandsA.execute("fill " + ORDERS);
        assertTrue(onA.last().startsWith("6,000 orders written to map orders in "), onA.last());
        LegioMap<String, Order> orders = b.memberMap(ComputeCommands.ORDERS);
        Map<String, Order> copy = new HashMap<>(orders);
        assertEquals(ORDERS, copy.size());
        assertEquals(
                "ORD-000001",
                OrderGenerator.generate(1, ComputeCommands.DEFAULT_SEED).get(0).id());
        assertEquals(
                OrderGenerator.generate(ORDERS, ComputeCommands.DEFAULT_SEED).get(4_321), copy.get("ORD-004322"));
        assertVaried(copy.values());

        // total, submitted from the lite member: equals the sum computed here, every partition once.
        BigDecimal sum = copy.values().stream().map(Order::amount).reduce(BigDecimal.ZERO, BigDecimal::add);
        onLite.clear();
        commandsLite.execute("total");
        List<String> total = onLite.lines();
        assertEquals(4, total.size(), String.join("\n", total));
        assertTrue(
                total.get(0)
                        .startsWith("total: 6,000 orders, " + ComputeCommands.euros(sum) + " EUR, average "
                                + ComputeCommands.euros(
                                        sum.divide(BigDecimal.valueOf(ORDERS), 2, java.math.RoundingMode.HALF_EVEN))
                                + " EUR, in "),
                total.get(0));
        assertTrue(total.get(0).contains(" ms: 271 partitions computed on 3 data members"), total.get(0));
        // One share line per data member: its own primary entries, summed there; together, the total.
        long shareOrders = 0;
        for (LegioNode node : data) {
            Set<String> local =
                    node.<String, Order>memberMap(ComputeCommands.ORDERS).localKeySet();
            assertFalse(local.isEmpty());
            BigDecimal localSum =
                    local.stream().map(k -> copy.get(k).amount()).reduce(BigDecimal.ZERO, BigDecimal::add);
            String expected = "  " + node.localMember() + ": " + ComputeCommands.number(local.size()) + " orders, "
                    + ComputeCommands.euros(localSum) + " EUR (";
            assertTrue(total.stream().anyMatch(l -> l.startsWith(expected)), expected + "\n" + total);
            shareOrders += local.size();
        }
        assertEquals(ORDERS, shareOrders);

        // top: the same ranking as computed here.
        Map<String, BigDecimal> byCity = new HashMap<>();
        Map<String, Long> countByCity = new HashMap<>();
        copy.values().forEach(o -> {
            byCity.merge(o.city(), o.amount(), BigDecimal::add);
            countByCity.merge(o.city(), 1L, Long::sum);
        });
        List<String> expectedTop = byCity.entrySet().stream()
                .sorted((x, y) -> y.getValue().compareTo(x.getValue()))
                .limit(5)
                .map(e -> e.getKey() + ": " + ComputeCommands.euros(e.getValue()) + " EUR, "
                        + ComputeCommands.plural(countByCity.get(e.getKey()), "order"))
                .toList();
        onA.clear();
        commandsA.execute("top 5");
        List<String> top = onA.lines();
        assertEquals(6, top.size(), String.join("\n", top));
        assertTrue(top.get(0).startsWith("top 5 of " + byCity.size() + " cities by amount, in "), top.get(0));
        assertTrue(top.get(0).endsWith(" over 271 partitions:"), top.get(0));
        for (int i = 0; i < 5; i++) {
            assertEquals("  " + (i + 1) + ". " + expectedTop.get(i), top.get(i + 1));
        }

        // where: runs on the key's primary, the only data member holding it locally.
        Map<String, String> cities = a.memberMap("cities");
        for (int i = 0; i < 12; i++) {
            cities.put("key-" + i, "value-" + i);
        }
        commandsLite.execute("use cities");
        Set<Member> owners = new HashSet<>();
        for (int i = 0; i < 12; i++) {
            String key = "key-" + i;
            Member owner = data.stream()
                    .filter(l -> l.memberMap("cities").localKeySet().contains(key))
                    .map(LegioNode::localMember)
                    .findFirst()
                    .orElseThrow();
            owners.add(owner);
            commandsLite.execute("where " + key);
            assertTrue(onLite.last().startsWith(key + " is on " + owner + ": read there"), onLite.last());
            assertTrue(onLite.last().contains("value = value-" + i + " ("), onLite.last());
        }
        assertTrue(owners.size() > 1, "12 keys on a single member: " + owners);
        commandsA.execute("where cities nowhere");
        assertTrue(onA.last().contains("value = (null) ("), onA.last());

        // nodes: one line per executor, excluding the lite console, primary entries that add up.
        onLite.clear();
        commandsLite.execute("nodes");
        List<String> nodes = onLite.lines();
        assertEquals(3, nodes.size(), String.join("\n", nodes));

        Set<String> listed = new LinkedHashSet<>();
        for (LegioNode node : data) {
            String expected = node.localMember() + ": ";
            String line = nodes.stream()
                    .filter(l -> l.startsWith(expected))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError(expected + "\n" + nodes));
            assertTrue(line.matches(".*: \\d+ processors?, heap \\d+ / \\d+ MiB, primary for .*"), line);
            assertTrue(
                    line.endsWith("primary for "
                            + ComputeCommands.plural(
                                    node.memberMap("cities").localKeySet().size(), "entry", "entries")
                            + " of cities and "
                            + ComputeCommands.number(node.memberMap(ComputeCommands.ORDERS)
                                    .localKeySet()
                                    .size()) + " of orders"),
                    line);
            listed.add(line);
        }
        assertEquals(3, listed.size());
        assertFalse(nodes.stream().anyMatch(l -> l.contains("(this node)")));

        // Errors and other commands.
        commandsA.execute("top many");
        assertEquals(
                "top: Invalid value for positional parameter at index 0 (<n>): 'many' is not an int; usage: top <n>",
                onA.last());
        commandsA.execute("fill");
        assertEquals("fill: Missing required parameter: '<count>'; usage: fill [--seed=<n>] <count>", onA.last());
        commandsA.execute("fill 0");
        assertEquals("fill: <count> must be at least 1", onA.last());
        commandsA.execute("top 0");
        assertEquals("top: <n> must be at least 1", onA.last());
    }

    /**
     * The console keeps only its own current version: a new version undeploys the older ones of
     * its prefix and leaves other applications alone. apps lists them, undeploy removes one.
     */
    @Test
    void consoleKeepsItsCurrentVersionOnlyAndListsAndUndeploysApplications() {
        int[] ports = TestPorts.free(2);
        String cluster = "apps-" + UUID.randomUUID();
        LegioNode a = start(cluster, false, ports[0], ports);
        LegioNode b = start(cluster, false, ports[1], ports);
        await(() -> started.stream().allMatch(l -> l.isReady() && l.members().size() == 2));
        Map<String, byte[]> classes = Map.of("old.Task", new byte[] {1, 2, 3});
        assertTrue(a.applications().deploy("legio-console-0000000000000000", classes));
        assertTrue(a.applications().deploy("billing-v1", classes));

        Captured onB = new Captured();
        ConsoleShell shell = onB.compute(b);
        String current =
                TaskClasses.of("legio-console", ComputeTasks.class, Order.class).application();
        shell.execute("nodes");
        assertEquals(
                List.of("billing-v1", current),
                a.applications().list().stream().map(app -> app.id()).toList());

        onB.clear();
        shell.execute("apps");
        List<String> lines = onB.lines();
        assertEquals(3, lines.size(), lines.toString());
        assertTrue(lines.get(0).startsWith("ID "), lines.get(0));
        assertTrue(lines.get(1).replaceAll("\\s+", " ").startsWith("billing-v1 1 3 "), lines.get(1));
        assertTrue(lines.get(2).startsWith(current + " "), lines.get(2));

        onB.clear();
        assertEquals(0, shell.execute("undeploy billing-v1"));
        assertEquals(1, shell.execute("undeploy billing-v1"));
        assertEquals(List.of(), onB.lines());
        shell.execute("apps");
        assertEquals(2, onB.lines().size(), onB.lines().toString());
        assertEquals(0, shell.execute("undeploy " + current));
        onB.clear();
        assertEquals(0, shell.execute("apps"));
        assertEquals(List.of(), onB.lines());
    }

    /** Fake data that does not read as fake: many customers and cities, spread amounts and dates. */
    private static void assertVaried(Collection<Order> orders) {
        Set<String> customers = orders.stream().map(Order::customer).collect(Collectors.toSet());
        Set<String> cities = orders.stream().map(Order::city).collect(Collectors.toSet());
        assertTrue(customers.size() > ORDERS / 10, customers.size() + " customers");
        assertTrue(cities.size() > 80, cities.size() + " cities");
        Map<String, Long> perCustomer =
                orders.stream().collect(Collectors.groupingBy(Order::customer, Collectors.counting()));
        long busiest =
                perCustomer.values().stream().mapToLong(Long::longValue).max().orElseThrow();
        assertTrue(busiest < ORDERS / 50, "one customer has " + busiest + " orders");
        BigDecimal min =
                orders.stream().map(Order::amount).min(BigDecimal::compareTo).orElseThrow();
        BigDecimal max =
                orders.stream().map(Order::amount).max(BigDecimal::compareTo).orElseThrow();
        assertTrue(min.compareTo(BigDecimal.TEN) < 0 && max.compareTo(BigDecimal.valueOf(1_000)) > 0, min + ".." + max);
        long distinctAmounts = orders.stream().map(Order::amount).distinct().count();
        assertTrue(distinctAmounts > ORDERS * 0.8, distinctAmounts + " distinct amounts");
        LocalDate first =
                orders.stream().map(Order::date).min(LocalDate::compareTo).orElseThrow();
        LocalDate last =
                orders.stream().map(Order::date).max(LocalDate::compareTo).orElseThrow();
        assertTrue(ChronoUnit.DAYS.between(first, last) > 350, first + ".." + last);
        assertTrue(orders.stream().map(Order::date).distinct().count() > 350);
    }

    private LegioNode start(String cluster, boolean lite, int port, int... seeds) {
        LegioConfig.Builder b = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .computeWorker(!lite)
                .liteMember(lite)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300));
        for (int s : seeds) {
            b.seeds("127.0.0.1:" + s);
        }
        LegioNode legio = LegioNode.start(b.build());
        started.add(legio);
        return legio;
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("cluster not formed");
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail(e);
            }
        }
    }
}
