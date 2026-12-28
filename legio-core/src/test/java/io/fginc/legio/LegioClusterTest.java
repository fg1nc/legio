package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.data.MapService;
import io.fginc.legio.internal.partition.PartitionTable;
import io.fginc.legio.spi.Clock;
import java.io.IOException;
import java.net.ConnectException;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.StandardProtocolFamily;
import java.net.StandardSocketOptions;
import java.nio.channels.DatagramChannel;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * Real nodes on 127.0.0.1, short timeouts. Crashes go through the node; network cuts through a
 * {@link LinkCutter} around the TCP transport.
 */
class LegioClusterTest {

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "test-" + UUID.randomUUID();
    private final LinkCutter links = new LinkCutter();

    record Order(String id, LocalDate date, List<String> lines) {}

    /** A record holding an enum and records; registered under type ids with Java serialization off below. */
    record Customer(String name, Level level, Map<String, Order> openOrders) {}

    enum Level {
        BRONZE,
        GOLD
    }

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void theBannerNamesTheClusterAndThisMemberAndIsPlainWithoutColor() {
        int[] ports = TestPorts.free(1);
        LegioNode a = start(ports[0]);

        String plain = a.banner(false);
        assertTrue(plain.contains("Divide et impera"), plain);
        assertTrue(plain.contains(a.info().clusterName()), plain);
        assertTrue(plain.contains(a.localMember().toString()), plain);
        assertTrue(plain.contains("data member"), plain);
        assertFalse(plain.contains("\u001b["), plain);
        assertTrue(a.banner(true).contains("\u001b["));
    }

    @Test
    void directProbesDoNotReachAnIsolatedPeerThroughACommonMember() throws Exception {
        int[] ports = TestPorts.free(3);
        String secret = UUID.randomUUID().toString();
        LegioNode bridge = start(diagnosticConfig(ports[0], secret).liteMember(true));
        LegioNode a = start(diagnosticConfig(ports[1], secret), ports[0]);
        awaitMembers(2, bridge, a);
        a.memberMap("orders").put("accepted", "one");
        Member left = a.localMember();
        Member right = new Member("east", "127.0.0.1", ports[2], false);
        links.cut(left, right);
        LegioNode b;
        try {
            b = start(diagnosticConfig(ports[2], secret).nodeId(right.uuid()), ports[0]);
            awaitMembers(3, bridge, a, b);
            await(
                    "copies waiting for the direct link",
                    () -> !b.info().migrations().isEmpty());
            assertInstanceOf(
                    ConnectException.class,
                    assertThrows(ExecutionException.class, () -> a.probe(right).get(3, TimeUnit.SECONDS))
                            .getCause());
            assertInstanceOf(
                    ConnectException.class,
                    assertThrows(ExecutionException.class, () -> b.probe(left).get(3, TimeUnit.SECONDS))
                            .getCause());
            assertNull(a.probe(bridge.localMember()).get(3, TimeUnit.SECONDS));
            assertNull(bridge.probe(right).get(3, TimeUnit.SECONDS));
            assertEquals(3, a.members().size());
            assertEquals(3, b.members().size());
        } finally {
            links.heal();
        }
        assertNull(a.probe(right).get(3, TimeUnit.SECONDS));
        assertNull(b.probe(left).get(3, TimeUnit.SECONDS));
        await("copies caught up", () -> a.clusterInfo().join().redundancy() == Redundancy.SAFE);
        assertTrue(b.info().migrations().isEmpty());
        assertEquals("one", b.memberMap("orders").get("accepted"));
    }

    private LegioConfig.Builder diagnosticConfig(int port, String secret) {
        return baseConfig(port)
                .clusterSecret(secret)
                .partitionCount(7)
                .probeInterval(Duration.ofSeconds(1))
                .probeTimeout(Duration.ofMillis(500))
                .suspicionTimeout(Duration.ofSeconds(5));
    }

    @Test
    void directProbesRejectTheLocalNodeAndAddressesOutsideTheCurrentView() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0]);
        LegioNode b = start(ports[1], ports[0]);
        awaitMembers(2, a, b);
        Member wrongEndpoint = new Member(b.localMember().uuid(), "127.0.0.1", ports[0], false);
        Member wrongId = new Member("unknown", "127.0.0.1", ports[1], false);
        for (Member target : List.of(a.localMember(), wrongEndpoint, wrongId)) {
            var failure = assertThrows(
                    CompletionException.class, () -> a.probe(target).join());
            assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        }
    }

    @Test
    void singleNodeBehavesAsAJavaConcurrentMap() {
        int[] ports = TestPorts.free(1);
        LegioNode a = start(ports[0]);
        Map<String, String> m = a.memberMap("m");

        assertNull(m.put("k", "v1"));
        assertEquals("v1", m.put("k", "v2"));
        assertEquals("v2", m.get("k"));
        assertEquals("v2", m.putIfAbsent("k", "x"));
        assertNull(m.putIfAbsent("k2", "y"));
        assertFalse(m.replace("k", "nope", "z"));
        assertTrue(m.replace("k", "v2", "v3"));
        assertFalse(m.remove("k2", "nope"));
        assertTrue(m.remove("k2", "y"));
        assertTrue(m.containsKey("k"));
        assertFalse(m.containsKey("k2"));
        assertEquals(1, m.size());
        assertEquals(Map.of("k", "v3"), new HashMap<>(m));
        assertEquals(Map.of("k", "v3"), m);

        // Map default methods work through the atomic operations.
        assertEquals("v3!", m.compute("k", (k, v) -> v + "!"));
        assertEquals("1", m.merge("count", "1", (x, y) -> x + y));
        assertEquals("11", m.merge("count", "1", (x, y) -> x + y));
        assertEquals("none", m.getOrDefault("missing", "none"));

        // Records and JDK collections, in the compact format.
        Map<String, Order> orders = a.memberMap("orders");
        Order order = new Order("A-42", LocalDate.of(2026, 12, 20), new ArrayList<>(List.of("bolt", "nut")));
        orders.put(order.id(), order);
        assertEquals(order, orders.get("A-42"));
        Map<Long, Map<String, Integer>> nested = a.memberMap("nested");
        nested.put(7L, new HashMap<>(Map.of("x", 1)));
        assertEquals(Map.of("x", 1), nested.get(7L));

        m.clear();
        assertTrue(m.isEmpty());
    }

    @Test
    void secondNodeSeesTheDataAndKeepsItWhenTheFirstCrashes() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);

        Map<String, Integer> onA = a.memberMap("orders");
        IntStream.range(0, 500).forEach(i -> onA.put("k" + i, i));
        Map<String, Integer> onB = b.memberMap("orders");
        IntStream.range(0, 500).forEach(i -> assertEquals(i, onB.get("k" + i)));

        a.node().crash();
        // Asked before the crash is detected: waits for the dead member's removal, then answers.
        assertEquals(500, onB.size());
        awaitMembers(1, b);
        IntStream.range(0, 500).forEach(i -> assertEquals(i, onB.get("k" + i)));
    }

    @Test
    void registeredRecordsTravelBetweenNodesWithoutJavaSerialization() {
        int[] ports = TestPorts.free(2);
        java.util.function.IntFunction<LegioConfig.Builder> config = port -> baseConfig(port)
                .registerType(Order.class, 100)
                .registerType(Customer.class, 101)
                .registerType(Level.class, 102)
                .javaSerialization(false);
        LegioNode a = start(config.apply(ports[0]), ports);
        LegioNode b = start(config.apply(ports[1]), ports);
        awaitMembers(2, a, b);

        Map<Order, Customer> onA = a.memberMap("customers");
        Map<String, Order> open = new HashMap<>();
        for (int i = 0; i < 200; i++) {
            Order order = new Order("O-" + i, LocalDate.of(2026, 12, 1).plusDays(i % 30), List.of("bolt", "nut-" + i));
            open.put(order.id(), order);
            onA.put(
                    order,
                    new Customer("customer-" + i, i % 2 == 0 ? Level.GOLD : Level.BRONZE, Map.of(order.id(), order)));
        }
        Map<Order, Customer> onB = b.memberMap("customers");
        for (Order order : open.values()) {
            Customer customer = onB.get(new Order(order.id(), order.date(), new ArrayList<>(order.lines())));
            assertNotNull(customer, order.id());
            assertEquals(Map.of(order.id(), order), customer.openOrders());
        }
        assertEquals(200, onB.size());
        assertTrue(onB.containsValue(new Customer("customer-7", Level.BRONZE, Map.of("O-7", open.get("O-7")))));

        // Java serialization is off on both nodes: a Serializable non-record is refused with its name.
        Map<String, Object> other = a.memberMap("other");
        LegioException refused =
                assertThrows(LegioException.class, () -> other.put("k", new java.util.concurrent.atomic.AtomicLong(1)));
        assertTrue(refused.getMessage().contains("java.util.concurrent.atomic.AtomicLong"), refused.getMessage());
    }

    @Test
    void threeNodesSurviveACrashAJoinAndTwoGracefulLeaves() {
        int[] ports = TestPorts.free(4);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        awaitMembers(3, a, b, c);
        Map<Integer, String> onC = c.memberMap("data");
        IntStream.range(0, 1000).forEach(i -> onC.put(i, "v" + i));

        b.node().crash();
        awaitMembers(2, a, c);
        assertAll(a.memberMap("data"), 1000);

        LegioNode d = start(ports[3], ports);
        awaitMembers(3, a, c, d);
        assertAll(d.memberMap("data"), 1000);

        a.shutdown();
        awaitMembers(2, c, d);
        assertAll(c.memberMap("data"), 1000);

        c.shutdown();
        awaitMembers(1, d);
        assertAll(d.memberMap("data"), 1000);
        assertEquals(1000, d.memberMap("data").size());
    }

    @Test
    void clusterInfoCountsRolesPartitionsAndEntriesAndSeesTheRedundancyComeBackAfterACrash() {
        int[] ports = TestPorts.free(4);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode c = start(ports[2], ports);
        LegioNode lite = startLite(ports[3], ports);
        awaitMembers(4, a, b, c, lite);
        Map<Integer, String> data = lite.memberMap("data");
        IntStream.range(0, 1000).forEach(i -> data.put(i, "v" + i));
        await("transfers done", () -> lite.clusterInfo().join().migrations().isEmpty());

        ClusterInfo info = lite.clusterInfo().join();
        assertEquals(Redundancy.SAFE, info.redundancy(), info::toString);
        assertTrue(info.complete());
        assertEquals(4, info.members().size());
        assertEquals(3, info.dataMembers().size());
        assertEquals(
                271, info.members().stream().mapToInt(MemberInfo::primaries).sum());
        assertEquals(271, info.members().stream().mapToInt(MemberInfo::backups).sum());
        assertEquals(
                1000,
                info.members().stream()
                        .mapToLong(m -> m.storage().orElseThrow().entries())
                        .sum());
        assertEquals(
                1000,
                info.members().stream()
                        .mapToLong(m -> m.storage().orElseThrow().backupEntries())
                        .sum());
        MemberInfo liteInfo =
                info.members().stream().filter(MemberInfo::local).findFirst().orElseThrow();
        assertTrue(liteInfo.member().lite());
        assertEquals(0, liteInfo.primaries() + liteInfo.backups());
        assertEquals(1, info.maps().size());
        assertEquals("data", info.maps().getFirst().name());
        assertEquals(1000, info.maps().getFirst().entries());
        assertTrue(info.toString().contains(" lite  ALIVE "), info::toString);

        // The local view knows the members and the table, but only this node's storage.
        ClusterInfo local = a.info();
        assertFalse(local.complete());
        assertEquals(Redundancy.SAFE, local.redundancy());
        assertEquals(
                271, local.members().stream().mapToInt(MemberInfo::primaries).sum());
        assertTrue(local.members().stream()
                .filter(m -> !m.local() && !m.member().lite())
                .allMatch(m -> m.storage().isEmpty()));

        b.node().crash();
        // Before the crash is detected, b is still listed but does not answer: its copies are missing.
        ClusterInfo afterCrash = a.clusterInfo().join();
        assertTrue(
                afterCrash.members().stream().anyMatch(m -> m.member().equals(b.localMember())), afterCrash::toString);
        assertEquals(Redundancy.AT_RISK, afterCrash.redundancy(), afterCrash::toString);
        assertTrue(afterCrash.partitionsAtRisk() > 0);
        assertFalse(afterCrash.complete());

        awaitMembers(3, a, c, lite);
        await("redundancy back to SAFE", () -> a.clusterInfo().join().redundancy() == Redundancy.SAFE);
        ClusterInfo healed = a.clusterInfo().join();
        assertTrue(healed.complete());
        assertEquals(
                271, healed.members().stream().mapToInt(MemberInfo::backups).sum());
        assertEquals(1000, healed.maps().getFirst().entries());
        assertEquals(
                1000,
                healed.members().stream()
                        .filter(m -> m.state() == MemberInfo.State.ALIVE)
                        .mapToLong(m -> m.storage().orElseThrow().backupEntries())
                        .sum());
        // b stays listed as dead, with nothing, until it is forgotten.
        MemberInfo dead = healed.members().stream()
                .filter(m -> m.member().equals(b.localMember()))
                .findFirst()
                .orElseThrow();
        assertEquals(MemberInfo.State.DEAD, dead.state());
        assertEquals(0, dead.primaries() + dead.backups());
    }

    @Test
    void nodesStartedTogetherFormOneCluster() throws Exception {
        int[] ports = TestPorts.free(3);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<CompletableFuture<LegioNode>> starts = new ArrayList<>();
            for (int port : ports) {
                starts.add(CompletableFuture.supplyAsync(() -> start(port, ports), pool));
            }
            LegioNode[] nodes = starts.stream().map(CompletableFuture::join).toArray(LegioNode[]::new);
            awaitMembers(3, nodes);
        }
    }

    @Test
    void aSplitClusterMergesBackAndKeepsTheLastWrites() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);
        Map<String, String> onA = a.memberMap("m");
        Map<String, String> onB = b.memberMap("m");
        onA.put("shared", "before");
        onA.put("removed-later", "x");

        links.cut(a.localMember(), b.localMember());
        awaitMembers(1, a);
        awaitMembers(1, b);
        onA.put("only-a", "1");
        onB.put("only-b", "2");
        onA.put("shared", "from-a");
        Thread.sleep(20);
        onB.put("shared", "from-b");
        onB.remove("removed-later");

        links.heal();
        awaitMembers(2, a, b);
        await(
                "data converged",
                () -> "from-b".equals(onA.get("shared"))
                        && "1".equals(onB.get("only-a"))
                        && "2".equals(onA.get("only-b"))
                        && onA.get("removed-later") == null);
        assertEquals(Map.of("shared", "from-b", "only-a", "1", "only-b", "2"), new HashMap<>(onB));
    }

    @Test
    void aWriteMadeAfterAnotherWinsEvenWhenItsMachineClockIsBehind() {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode c = start(ports[1], ports);
        LegioNode b = start(baseConfig(ports[2]).clock(new LateClock(Duration.ofSeconds(30))), ports);
        awaitMembers(3, a, b, c);
        Map<String, String> onA = a.memberMap("m");
        Map<String, String> onB = b.memberMap("m");
        List<String> keys = IntStream.range(0, 200).mapToObj(i -> "k" + i).toList();
        keys.forEach(k -> onA.put(k, "from-a"));
        // Every answer carries its sender's clock: b's clock now runs after a's writes.
        keys.forEach(k -> assertEquals("from-a", onB.get(k)));

        links.cut(b.localMember(), a.localMember());
        links.cut(b.localMember(), c.localMember());
        awaitMembers(2, a, c);
        awaitMembers(1, b);
        // b's machine clock says 30 s earlier; a third of the keys have no copy on b's side.
        keys.forEach(k -> onB.put(k, "from-b"));

        links.heal();
        awaitMembers(3, a, b, c);
        await("b's later writes kept", () -> keys.stream().allMatch(k -> "from-b".equals(onA.get(k))));
    }

    @Test
    void multicastFindsTheOtherNodeWithoutAnyAddress() {
        int[] ports = TestPorts.free(2);
        int multicastPort = 40000 + (int) (Math.random() * 20000);
        // Probe the network independently so a discovery regression still fails the test.
        try (var channel = DatagramChannel.open(StandardProtocolFamily.INET)) {
            var socket = channel.socket();
            socket.bind(new InetSocketAddress(0));
            var group = new InetSocketAddress("239.255.76.73", socket.getLocalPort());
            var loopback = NetworkInterface.getByInetAddress(InetAddress.getByName("127.0.0.1"));
            channel.setOption(StandardSocketOptions.IP_MULTICAST_IF, loopback);
            channel.setOption(StandardSocketOptions.IP_MULTICAST_LOOP, true);
            channel.join(group.getAddress(), loopback);
            socket.setSoTimeout(1500);
            socket.send(new DatagramPacket(new byte[] {1}, 1, group));
            socket.receive(new DatagramPacket(new byte[1], 1));
        } catch (IOException e) {
            Assumptions.abort("IPv4 multicast loopback unavailable: " + e);
        }
        LegioNode a = LegioNode.start(baseConfig(ports[0])
                .multicast("239.255.76.73", multicastPort)
                .joinWait(Duration.ofSeconds(1))
                .build());
        started.add(a);
        LegioNode b = LegioNode.start(baseConfig(ports[1])
                .multicast("239.255.76.73", multicastPort)
                .joinWait(Duration.ofSeconds(1))
                .build());
        started.add(b);
        awaitMembers(2, a, b);
        a.<String, String>memberMap("m").put("hello", "world");
        assertEquals("world", b.<String, String>memberMap("m").get("hello"));
    }

    @Test
    void aLiteMemberReadsAndWritesThroughTheDataMembersAndHoldsNoPartition() {
        int[] ports = TestPorts.free(3);
        // Started first, the lite member forms the cluster the data members join: it holds no data.
        LegioNode lite = startLite(ports[0], ports);
        LegioNode a = start(ports[1], ports);
        LegioNode b = start(ports[2], ports);
        awaitMembers(3, lite, a, b);
        assertTrue(lite.localMember().lite());
        assertFalse(a.localMember().lite());

        Map<Integer, String> onLite = lite.memberMap("data");
        IntStream.range(0, 300).forEach(i -> onLite.put(i, "v" + i));
        assertAll(onLite, 300);
        assertAll(b.memberMap("data"), 300);
        assertEquals(300, onLite.size());
        assertEquals("v7", onLite.replace(7, "w7"));
        assertEquals("w7", a.<Integer, String>memberMap("data").get(7));

        for (LegioNode node : List.of(lite, a, b)) {
            PartitionTable table = node.node().partitions().table();
            for (int p = 0; p < table.partitionCount(); p++) {
                List<Member> replicas = table.replicas(p);
                assertEquals(2, replicas.size(), "partition " + p);
                assertTrue(replicas.stream().noneMatch(Member::lite), "partition " + p + " on a lite member");
            }
        }

        // Each key is local to exactly one data member, none to the lite member.
        Set<Integer> onA = a.<Integer, String>memberMap("data").localKeySet();
        Set<Integer> onB = b.<Integer, String>memberMap("data").localKeySet();
        assertTrue(lite.memberMap("data").localKeySet().isEmpty());
        assertFalse(onA.isEmpty() || onB.isEmpty(), onA.size() + " + " + onB.size());
        assertTrue(Collections.disjoint(onA, onB));
        Set<Integer> union = new HashSet<>(onA);
        union.addAll(onB);
        assertEquals(IntStream.range(0, 300).boxed().collect(Collectors.toSet()), union);

        onLite.clear();
        assertTrue(onLite.isEmpty());
        assertTrue(a.memberMap("data").localKeySet().isEmpty());
    }

    @Test
    void restartingALiteMemberAfterAShutdownMovesNoData() {
        restartingALiteMemberMovesNoData(false);
    }

    @Test
    void restartingALiteMemberAfterACrashMovesNoData() {
        restartingALiteMemberMovesNoData(true);
    }

    private void restartingALiteMemberMovesNoData(boolean crash) {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(ports[0], ports);
        LegioNode b = start(ports[1], ports);
        LegioNode lite = startLite(ports[2], ports);
        awaitMembers(3, a, b, lite);
        Map<Integer, String> onLite = lite.memberMap("data");
        IntStream.range(0, 500).forEach(i -> onLite.put(i, "v" + i));
        List<List<String>> before = replicaIds(a);
        assertEquals(before, replicaIds(lite));

        if (crash) {
            lite.node().crash();
        } else {
            lite.shutdown();
            awaitMembers(2, a, b);
        }
        // Same address: a crashed lite member is replaced as soon as its successor joins.
        LegioNode next = startLite(ports[2], ports);
        awaitMembers(3, a, b, next);

        assertAll(next.memberMap("data"), 500);
        assertEquals(500, next.memberMap("data").size());
        for (LegioNode node : List.of(a, b, next)) {
            assertEquals(before, replicaIds(node), "replicas seen by " + node.localMember());
        }
    }

    @Test
    void withoutADataMemberOperationsFailClearlyWithinTheOperationTimeout() {
        int[] ports = TestPorts.free(3);
        Duration timeout = Duration.ofSeconds(1);
        LegioNode x = start(baseConfig(ports[0]).liteMember(true).operationTimeout(timeout), ports);
        LegioNode y = start(baseConfig(ports[1]).liteMember(true).operationTimeout(timeout), ports);
        awaitMembers(2, x, y);
        Map<String, String> m = x.memberMap("m");

        long t0 = System.nanoTime();
        LegioException e = assertThrows(LegioException.class, () -> m.put("k", "v"));
        Duration took = Duration.ofNanos(System.nanoTime() - t0);
        assertEquals(MapService.NO_DATA_MEMBER, e.getMessage());
        assertTrue(took.compareTo(timeout) >= 0 && took.compareTo(timeout.multipliedBy(3)) < 0, "took " + took);
        LegioException scan = assertThrows(LegioException.class, m::size);
        assertEquals(MapService.NO_DATA_MEMBER, scan.getMessage());

        // A data member joining makes the cluster usable.
        LegioNode data = start(ports[2], ports);
        awaitMembers(3, x, y, data);
        assertNull(m.put("k", "v"));
        assertEquals("v", y.<String, String>memberMap("m").get("k"));
        assertNotNull(data.node().partitions().table().primary(0));
    }

    @Test
    void localCopiesBootstrapAndMergeAfterPartition() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0], ports);
        Map<String, Integer> local = a.memberReplicatedMap("prices");
        local.put("apple", 3);
        Set<String> left = a.memberSet("tags");
        left.add("red");
        left.add("blue");
        a.counter("sales").addAndGet(5);
        LegioNode b = startLite(ports[1], ports);
        awaitMembers(2, a, b);
        Map<String, Integer> other = b.memberReplicatedMap("prices");
        Set<String> right = b.memberSet("tags");
        await(
                "initial replica",
                () -> other.equals(local)
                        && right.equals(left)
                        && b.counter("sales").get() == 5);
        links.cut(a.localMember(), b.localMember());
        awaitMembers(1, a, b);
        assertEquals(3, other.get("apple"));
        local.entrySet().iterator().next().setValue(4);
        other.put("pear", 2);
        left.clear();
        assertFalse(right.add("red"));
        right.add("green");
        assertEquals(3, a.counter("sales").addAndGet(-2));
        assertEquals(6, b.counter("sales").incrementAndGet());
        links.heal();
        awaitMembers(2, a, b);
        Set<String> expected = Set.of("red", "green");
        await(
                "repair",
                () -> local.equals(Map.of("apple", 4, "pear", 2))
                        && other.equals(local)
                        && left.equals(expected)
                        && right.equals(expected)
                        && a.counter("sales").get() == 4
                        && b.counter("sales").get() == 4);
        other.keySet().remove("pear");
        await("removal", () -> !local.containsKey("pear"));
    }

    @Test
    void checkedQueueRejectsAnIncompatibleHeadBeforeRemoval() {
        var node = start(TestPorts.one());
        var queue = node.memberQueue("mixed", 3);
        var strings = node.memberQueue("mixed", 3, String.class);
        queue.add(42);
        strings.add("tail");
        assertThrows(ClassCastException.class, strings::peek);
        assertThrows(ClassCastException.class, strings::poll);
        assertThrows(ClassCastException.class, strings::take);
        assertThrows(ClassCastException.class, () -> strings.iterator().next());
        assertEquals(42, queue.poll());
        assertEquals("tail", strings.poll());
        assertTrue(queue.isEmpty());
    }

    @Test
    void blockingQueueSharesCapacityOrderAndWakeups() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0]);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);
        var q = a.<String>memberQueue("jobs", 2);
        var worker = b.<String>memberQueue("jobs", 2);
        assertThrows(NullPointerException.class, () -> q.offer(null));
        // A handle and its reads write nothing: the first write fixes the capacity.
        var reader = b.<String>memberQueue("jobs", 1);
        assertEquals(0, reader.size());
        assertNull(reader.peek());
        assertNull(reader.poll());
        q.put("one");
        assertThrows(IllegalArgumentException.class, () -> b.memberQueue("jobs", 3));
        assertThrows(IllegalArgumentException.class, reader::size);
        q.put("two");
        assertFalse(worker.offer("full", 20, java.util.concurrent.TimeUnit.MILLISECONDS));
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var pending = threads.submit(() -> {
                worker.put("three");
                return true;
            });
            assertEquals("one", q.take());
            assertTrue(pending.get(5, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals("two", worker.peek());
            List<String> drained = new ArrayList<>();
            assertEquals(2, q.drainTo(drained));
            assertEquals(List.of("two", "three"), drained);
            assertNull(worker.poll(10, java.util.concurrent.TimeUnit.MILLISECONDS));
            var take = threads.submit(worker::take);
            q.add("next");
            assertEquals("next", take.get(5, java.util.concurrent.TimeUnit.SECONDS));
            var blocked = threads.submit(() -> {
                Thread.currentThread().interrupt();
                assertThrows(InterruptedException.class, worker::take);
                return Thread.currentThread().isInterrupted();
            });
            assertFalse(blocked.get(5, java.util.concurrent.TimeUnit.SECONDS));
        }
    }

    @Test
    void topicRetainsIndependentCursorsAndReportsOverruns() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0]);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);
        var topic = a.<String>memberTopic("news", 2);
        var slow = topic.subscribe("slow");
        assertEquals(0, topic.publish("a"));
        topic.publish("b");
        assertEquals("a", topic.subscribe("fast").poll());
        topic.publish("c");
        assertEquals(new ReliableTopic.Batch<>(1, 3, 1, List.of("b")), topic.read(0, 1));
        assertEquals(new ReliableTopic.Batch<>(1, 3, 1, List.of("b", "c")), topic.read(0, 2));
        assertEquals(new ReliableTopic.Batch<>(1, 3, 2, List.of("c")), topic.read(2, 2));
        assertTrue(topic.read(3, 2).messages().isEmpty());
        assertEquals(1, topic.read(0, 0).oldest());
        assertThrows(IllegalArgumentException.class, () -> topic.read(1, -1));
        var resumed = b.<String>memberTopic("news", 2).subscribe("fast");
        assertEquals("b", resumed.poll());
        assertEquals("c", resumed.poll());
        assertNull(resumed.poll());
        assertThrows(IllegalStateException.class, slow::poll);
        slow.resumeAtOldest();
        assertEquals("b", slow.poll());
    }

    @Test
    void idsIncreaseLocallyAndRemainDistinctWithoutConnectivity() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0]);
        LegioNode b = start(ports[1], ports);
        links.cut(a.localMember(), b.localMember());
        Set<String> seen = new HashSet<>();
        for (LegioNode node : List.of(a, b)) {
            String previous = "";
            for (int i = 0; i < 10000; i++) {
                String id = node.nextId();
                assertTrue(id.compareTo(previous) > 0);
                assertTrue(seen.add(id));
                previous = id;
            }
        }
        links.heal();
    }

    @Test
    void queueAndSubscriberPositionSurviveMemberLoss() {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0]);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);
        await("backups ready", () -> a.clusterInfo().join().redundancy() == Redundancy.SAFE);
        a.memberQueue("jobs", 3).add("job");
        var topic = a.<String>memberTopic("news", 3);
        topic.publish("seen");
        topic.publish("unseen");
        assertEquals("seen", topic.subscribe("reader").poll());
        a.node().crash();
        awaitMembers(1, b);
        assertEquals("job", b.memberQueue("jobs", 3).poll());
        assertEquals("unseen", b.memberTopic("news", 3).subscribe("reader").poll());
    }

    @Test
    void competingConsumersClaimEachJobOnlyOnce() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode a = start(ports[0]);
        LegioNode b = start(ports[1], ports);
        awaitMembers(2, a, b);
        var jobs = a.<Integer>memberQueue("work");
        var remote = b.<Integer>memberQueue("work");
        assertThrows(IllegalArgumentException.class, () -> jobs.drainTo(remote));
        List<Integer> expected = IntStream.range(0, 40).boxed().toList();
        jobs.addAll(expected);
        List<Integer> received = Collections.synchronizedList(new ArrayList<>());
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = threads.submit(() -> jobs.drainTo(received));
            var second = threads.submit(() -> remote.drainTo(received));
            assertEquals(40, first.get() + second.get());
        }
        assertEquals(expected, received.stream().sorted().toList());
    }

    // --- helpers ------------------------------------------------------------------------------

    private LegioConfig.Builder baseConfig(int port) {
        return LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .transportFactory(links)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
    }

    private LegioNode start(int port, int... seedPorts) {
        return start(baseConfig(port), seedPorts);
    }

    private LegioNode startLite(int port, int... seedPorts) {
        return start(baseConfig(port).liteMember(true), seedPorts);
    }

    private LegioNode start(LegioConfig.Builder builder, int... seedPorts) {
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        builder.multicast(false);
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    /** For each partition, the uuids of its replicas, primary first, as {@code node} computes them. */
    private static List<List<String>> replicaIds(LegioNode node) {
        PartitionTable table = node.node().partitions().table();
        return IntStream.range(0, table.partitionCount())
                .mapToObj(p -> table.replicas(p).stream().map(Member::uuid).toList())
                .toList();
    }

    /** The machine's clock, {@code lag} behind. */
    private record LateClock(Duration lag) implements Clock {
        @Override
        public long millis() {
            return System.currentTimeMillis() - lag.toMillis();
        }

        @Override
        public long nanos() {
            return System.nanoTime();
        }
    }

    private static void assertAll(Map<Integer, String> map, int count) {
        for (int i = 0; i < count; i++) {
            assertEquals("v" + i, map.get(i), "key " + i);
        }
    }

    private static void awaitMembers(int count, LegioNode... nodes) {
        await(count + " members", () -> {
            for (LegioNode n : nodes) {
                if (!n.isReady() || n.members().size() != count) {
                    return false;
                }
            }
            return true;
        });
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted");
            }
        }
        fail("Timed out waiting for " + what);
    }
}
