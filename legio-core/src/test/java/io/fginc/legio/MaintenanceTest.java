package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.MaintenanceStatus.Phase;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.files.api.LegioFiles;
import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MaintenanceTest {
    private int minimum;
    private final LinkCutter links = new LinkCutter();

    private final String cluster = "drain-" + UUID.randomUUID();
    private final List<LegioNode> nodes = new ArrayList<>();

    @TempDir
    Path dir;

    @AfterEach
    void close() {
        nodes.forEach(n -> n.node().crash());
    }

    private LegioNode start(int port, int seed, boolean lite) {
        var b = LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .clusterName(cluster)
                .port(port)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .liteMember(lite)
                .partitionCount(31)
                .fileStorageMaxBytes(2 * 1024 * 1024)
                .transportFactory(links)
                .dataDir(dir.resolve("member-" + port))
                .syncInterval(Duration.ofMillis(150))
                .probeInterval(Duration.ofMillis(200))
                .probeTimeout(Duration.ofMillis(100))
                .callTimeout(Duration.ofSeconds(2));
        if (minimum > 0)
            b.map("protected-*", MapConfig.builder().minClusterSize(minimum).build());
        if (seed != port) b.seeds("127.0.0.1:" + seed);
        LegioNode member = LegioNode.start(b.build());
        nodes.add(member);
        return member;
    }

    private void cluster(int servers) throws Exception {
        int[] ports = TestPorts.free(servers + 1);
        for (int p : ports) start(p, ports[0], p == ports[servers]);
        await(() -> nodes.stream()
                .allMatch(n -> n.members().size() == ports.length
                        && n.node().partitions().copies().stream().allMatch(c -> c.state() == ReplicaState.ACTIVE)));
    }

    private static void await(BooleanSupplier done) throws Exception {
        long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!done.getAsBoolean()) {
            if (System.nanoTime() > end) fail("Timed out waiting for convergence");
            Thread.sleep(50);
        }
    }

    private static long generation(LegioNode n) {
        return n.node().membership().generation(n.localMember().uuid());
    }

    @Test
    void passiveMemberCanReadButCannotChangeDistributedStructures() throws Exception {
        cluster(1);
        var member = nodes.getFirst();
        var counter = member.counter("n");
        var set = member.<String>memberSet("s");
        var map = member.<String, String>memberReplicatedMap("m");
        var queue = member.<String>memberQueue("q", 2);
        var topic = member.<String>memberTopic("t", 2);
        counter.incrementAndGet();
        set.add("one");
        map.put("k", "v");
        queue.offer("item");
        topic.publish("event");
        var cursor = topic.subscribe("reader");
        member.node().membership().setClusterState(ClusterState.PASSIVE);
        assertThrows(LegioException.class, counter::incrementAndGet);
        assertThrows(LegioException.class, () -> set.remove("one"));
        assertThrows(LegioException.class, () -> map.remove("k"));
        assertThrows(LegioException.class, queue::poll);
        assertThrows(LegioException.class, () -> topic.publish("next"));
        assertThrows(LegioException.class, cursor::poll);
        assertEquals(1, counter.get());
        assertTrue(set.contains("one"));
        assertEquals("v", map.get("k"));
        assertEquals("item", queue.peek());
        assertEquals(List.of("event"), topic.read(0, 2).messages());
    }

    @Test
    void admittedServiceCanFinishDuringMaintenanceButCannotWriteWhilePassive() throws Exception {
        cluster(4);
        var member = nodes.getFirst();
        var service = new io.fginc.legio.spi.ServiceDirectory.Capability("example", 1);
        var control = MemberContext.of(member).maps(service);
        String name = service.controlPrefix() + "inflight";
        var records = control.<String, String>systemMap(name);
        records.put("job", "running");
        var format = MemberContext.systemFormat();
        var key = format.toBytes("job");
        var done = format.toBytes("done");
        var data = control.<String, String>dataMap("bundles");
        data.put("item", "v1");
        assertThrows(IllegalArgumentException.class, () -> member.memberMap("__legio.service-data:example/bundles"));
        assertThrows(
                IllegalArgumentException.class,
                () -> MemberContext.of(member).requireReadable("__legio.service-data:example/bundles"));
        assertThrows(IllegalArgumentException.class, () -> member.memberMap(name));
        assertThrows(IllegalArgumentException.class, () -> control.clear("users"));
        var nested = new io.fginc.legio.spi.ServiceDirectory.Capability("example.other", 1);
        assertThrows(IllegalArgumentException.class, () -> control.clear(nested.controlPrefix() + "inflight"));
        var users = member.<String, String>memberMap("users");
        member.startMaintenance(member.localMember().uuid(), generation(member));
        assertThrows(LegioException.class, () -> users.put("key", "value"));
        assertThrows(LegioException.class, () -> data.put("item", "v2"));
        assertEquals("running", records.put("job", "done"));
        assertTrue(control.exchange(null, name, key, done, done).applied());
        member.node().membership().setClusterState(ClusterState.PASSIVE);
        assertThrows(LegioException.class, () -> control.exchange(null, name, key, done, null));
        assertThrows(LegioException.class, () -> records.put("job", "updated"));
        assertEquals("done", records.get("job"));
        assertThrows(LegioException.class, () -> users.put("key", "value"));
    }

    @Test
    void transfersWritesAndFilesBeforeStoppingAndRejoinsOnlyOnRequest() throws Exception {
        cluster(4);
        LegioNode a = nodes.getFirst(), console = nodes.getLast();
        String uuid = a.localMember().uuid();
        long generation = generation(a);
        LegioMap<Integer, String> map = console.memberMap("orders");
        byte[] content = new byte[1024 * 64];
        new java.util.Random(1).nextBytes(content);
        for (int k = 0; k < 12; k++) LegioFiles.on(console, "data").write("f" + k, new ByteArrayInputStream(content));
        a.counter("counts").addAndGet(42);
        for (int k = 0; k < 120; k++) map.put(k, "before");
        try (var writer = Executors.newVirtualThreadPerTaskExecutor()) {
            var writes = writer.submit(() -> {
                for (int k = 0; k < 120; k++) map.put(k, "after-" + k);
            });
            a.startMaintenance(uuid, generation);
            a.startMaintenance(uuid, generation);
            writes.get();
        }
        await(() -> a.maintenanceStatus().phase() == Phase.READY);
        assertEquals(0, a.maintenanceStatus().partitions());
        assertEquals(0, a.maintenanceStatus().blocks());
        assertEquals(0, a.maintenanceStatus().blockBytes());
        assertEquals(5, console.members().size());
        assertEquals(3, console.node().membership().view().dataMembers().size());
        LegioNode b = nodes.get(1);
        assertThrows(
                LegioException.class, () -> b.startMaintenance(b.localMember().uuid(), generation(b)));
        a.shutdownAfterMaintenance(uuid, generation);
        await(() -> console.members().size() == 4);
        assertEquals(Redundancy.SAFE, console.clusterInfo().join().redundancy());
        assertEquals(42, b.counter("counts").get());
        for (int k = 0; k < 120; k++) assertEquals("after-" + k, map.get(k));
        for (int k = 0; k < 12; k++)
            try (var in = LegioFiles.on(console, "data").newInputStream("f" + k)) {
                assertArrayEquals(content, in.readAllBytes());
            }
        LegioNode restarted = start(a.localMember().port(), b.localMember().port(), false);
        assertEquals(uuid, restarted.localMember().uuid());
        assertEquals(Phase.BLOCKED, restarted.maintenanceStatus().phase());
        assertTrue(restarted.node().partitions().copies().isEmpty());
        assertThrows(LegioException.class, () -> restarted.resumeMember(uuid, generation));
        restarted.resumeMember(uuid, generation(restarted));
        await(() -> restarted.info().partitions().stream()
                .anyMatch(p -> p.replicas().contains(restarted.localMember())));
    }

    @Test
    void previewKeepsWritesOpenAndPredictsTheActualNewOwners() throws Exception {
        cluster(4);
        LegioNode target = nodes.getFirst();
        String id = target.localMember().uuid();
        long generation = generation(target);
        var map = target.<Integer, Integer>memberMap("orders");
        for (int k = 0; k < 120; k++) map.put(k, k);
        var partitions = target.node().partitions();
        var before = partitions.table();
        var peers = target.node().membership().view();
        var marker = dir.resolve("member-" + target.localMember().port()).resolve("maintenance");
        assertThrows(LegioException.class, () -> target.previewMaintenance(id, generation - 1));
        var request = new FutureTask<>(() -> target.previewMaintenance(id, generation));
        var counter = target.counter("updates");
        partitions.withLock(0, () -> {
            Thread preview = Thread.ofPlatform().start(request);
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (preview.getState() != Thread.State.BLOCKED && !request.isDone() && System.nanoTime() < deadline)
                Thread.onSpinWait();
            assertEquals(Thread.State.BLOCKED, preview.getState());
            assertFalse(target.inMaintenance());
            assertEquals(1, counter.incrementAndGet());
            return null;
        });
        var result = request.get();
        assertTrue(result.feasible(), result.reason());
        assertTrue(result.destinations().stream().anyMatch(d -> d.liveBytes() > 0));
        assertEquals(
                partitions.copies().size(),
                result.destinations().stream().mapToInt(d -> d.copies()).sum());
        assertSame(before, partitions.table());
        assertEquals(peers, target.node().membership().view());
        assertFalse(Files.exists(marker));
        assertEquals(Phase.ACTIVE, target.maintenanceStatus().phase());
        map.put(120, 120);
        target.startMaintenance(id, generation);
        await(() -> target.maintenanceStatus().phase() == Phase.READY);
        assertTrue(Files.exists(marker));
        assertFalse(target.previewMaintenance(id, generation).feasible());
        assertEquals(Phase.READY, target.maintenanceStatus().phase());
        var after = partitions.table();
        for (var destination : result.destinations()) {
            Member dest = destination.member();
            assertFalse(dest.lite());
            int copies = 0, primaries = 0;
            for (int p = 0; p < before.partitionCount(); p++) {
                if (after.isReplica(p, dest.uuid()) && !before.isReplica(p, dest.uuid())) copies++;
                if (dest.equals(after.primary(p)) && !dest.equals(before.primary(p))) primaries++;
            }
            assertEquals(copies, destination.copies());
            assertEquals(primaries, destination.primaries());
        }
    }

    @Test
    void closesAdmissionBeforeAnyPeerHasVoted() throws Exception {
        cluster(3);
        LegioNode target = nodes.getFirst();
        String id = target.localMember().uuid();
        long generation = generation(target);
        var map = target.<String, String>memberMap("blocked");
        var counter = target.counter("counter");
        counter.incrementAndGet();
        var partitions = target.node().partitions();
        int primary = java.util.stream.IntStream.range(0, 31)
                .filter(partitions::isPrimary)
                .findFirst()
                .orElseThrow();
        int backup = partitions.copies().stream()
                .mapToInt(copy -> copy.partition())
                .filter(p -> !partitions.isPrimary(p))
                .findFirst()
                .orElseThrow();
        var delayed = new io.fginc.legio.spi.Versioned(
                new byte[] {1}, 1, partitions.table().primary(backup).uuid());
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            // Hold the first local snapshot open, before verify can send any peer request.
            var result = partitions.withLock(0, () -> {
                var request = executor.submit(() -> target.startMaintenance(id, generation));
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (!target.inMaintenance() && System.nanoTime() < deadline) Thread.onSpinWait();
                assertTrue(target.inMaintenance());
                assertTrue(target.node().membership().view().maintenance().isEmpty());
                assertTrue(!partitions.serves(primary));
                assertEquals(
                        io.fginc.legio.internal.partition.PartitionService.BackupVerdict.NOT_REPLICA,
                        partitions.applyBackup(
                                backup,
                                "blocked",
                                new byte[] {1},
                                delayed,
                                partitions.epoch(backup),
                                io.fginc.legio.internal.partition.EventMark.NONE));
                assertThrows(LegioException.class, () -> map.put("k", "must not be relayed"));
                assertThrows(LegioException.class, counter::incrementAndGet);
                return request;
            });
            assertEquals(Phase.DRAINING, result.get().phase());
        }
        assertTrue(!partitions.serves(primary));
        assertThrows(LegioException.class, () -> target.memberReplicatedMap("r").put("k", "v"));
        assertThrows(LegioException.class, () -> map.put("k", "still blocked"));
        target.resumeMember(id, generation);
        map.put("k", "allowed");
        assertEquals("allowed", map.get("k"));
    }

    @Test
    void refusesTooFewDataMembersEvenWithLiteObserver() throws Exception {
        cluster(2);
        LegioNode a = nodes.getFirst();
        assertThrows(
                LegioException.class, () -> a.startMaintenance(a.localMember().uuid(), generation(a)));
        a.<String, String>memberMap("reopened").put("key", "written");
        assertEquals(
                "written", nodes.getLast().<String, String>memberMap("reopened").get("key"));
        assertThrows(IllegalArgumentException.class, () -> a.setMemberAttribute("legio.maintenance", "READY"));
        assertEquals(Phase.ACTIVE, a.maintenanceStatus().phase());
    }

    @Test
    void refusesWhenTheOnlyNewBlockDestinationIsFull() throws Exception {
        cluster(3);
        var files = LegioFiles.on(nodes.getLast(), "docs");
        byte[] content = new byte[64 * 1024];
        new java.util.Random(2).nextBytes(content);
        files.write("file", new ByteArrayInputStream(content));
        LegioNode target = nodes.stream()
                .filter(n -> n.node().blocks().blockCount() > 0)
                .findFirst()
                .orElseThrow();
        LegioNode destination = nodes.stream()
                .filter(n -> !n.localMember().lite() && n.node().blocks().blockCount() == 0)
                .findFirst()
                .orElseThrow();
        // Reserve all remaining space on the third server after the two real replicas are confirmed.
        var store = destination.node().blocks();
        store.write(0, "reservation", new byte[0], new byte[2 * 1024 * 1024]);
        String uuid = target.localMember().uuid();
        long generation = generation(target);
        var table = target.node().partitions().table();
        var preview = target.previewMaintenance(uuid, generation);
        assertFalse(preview.feasible());
        assertTrue(preview.reason().contains(destination.localMember().uuid()), preview.reason());
        assertTrue(preview.destinations().stream()
                .anyMatch(d -> d.member().equals(destination.localMember()) && d.blockBytes() >= content.length));
        assertFalse(Files.exists(
                dir.resolve("member-" + target.localMember().port()).resolve("maintenance")));
        assertSame(table, target.node().partitions().table());
        assertFalse(target.inMaintenance());
        target.memberMap("writable").put("k", "still active");
        var refusal = assertThrows(LegioException.class, () -> target.startMaintenance(uuid, generation));
        assertEquals(preview.reason(), refusal.getMessage());
        assertTrue(refusal.getMessage().contains("block capacity"), refusal.getMessage());
        assertEquals(Phase.ACTIVE, target.maintenanceStatus().phase());
        assertThrows(LegioException.class, () -> target.shutdownAfterMaintenance(uuid, generation));
        store.delete(0, "reservation");
        target.startMaintenance(uuid, generation);
        await(() -> target.maintenanceStatus().phase() == Phase.READY);
        target.shutdownAfterMaintenance(uuid, generation);
        try (var in = files.newInputStream("file")) {
            assertArrayEquals(content, in.readAllBytes());
        }
    }

    @Test
    void enforcesMapQuorumAndClusterPolicyBeforePlacementChanges() throws Exception {
        minimum = 3;
        cluster(3);
        LegioNode a = nodes.getFirst();
        String uuid = a.localMember().uuid();
        long generation = generation(a);
        assertTrue(assertThrows(LegioException.class, () -> a.startMaintenance(uuid, generation))
                .getMessage()
                .contains("quorum"));
        assertTrue(a.previewMaintenance(uuid, generation).reason().contains("quorum"));
        a.setClusterState(ClusterState.FROZEN);
        assertTrue(a.previewMaintenance(uuid, generation).reason().contains("ACTIVE"));
        assertTrue(assertThrows(LegioException.class, () -> a.startMaintenance(uuid, generation))
                .getMessage()
                .contains("ACTIVE"));
        assertEquals(Phase.ACTIVE, a.maintenanceStatus().phase());
    }

    @Test
    void onlyOneConcurrentCandidateCanDrainAndLiteObserversMayDisconnect() throws Exception {
        cluster(4);
        LegioNode a = nodes.getFirst(), b = nodes.get(1);
        var barrier = new java.util.concurrent.CyclicBarrier(2);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var starts = List.of(a, b).stream()
                    .map(n -> executor.submit(() -> {
                        barrier.await();
                        try {
                            n.startMaintenance(n.localMember().uuid(), generation(n));
                            return 1;
                        } catch (LegioException refused) {
                            return 0;
                        }
                    }))
                    .toList();
            assertTrue(starts.get(0).get() + starts.get(1).get() <= 1);
        }
        if (a.maintenanceStatus().phase() == Phase.ACTIVE
                && b.maintenanceStatus().phase() == Phase.ACTIVE)
            a.startMaintenance(a.localMember().uuid(), generation(a));
        LegioNode target = a.maintenanceStatus().phase() == Phase.ACTIVE ? b : a;
        nodes.getLast().shutdown();
        await(() -> target.maintenanceStatus().phase() == Phase.READY);
        target.resumeMember(target.localMember().uuid(), generation(target));
        await(() -> !target.node().partitions().copies().isEmpty());
    }

    @Test
    void keepsCopiesWhenDestinationIsLostDuringHandoff() throws Exception {
        cluster(3);
        LegioNode target = nodes.getFirst(), other = nodes.get(1);
        String uuid = target.localMember().uuid();
        long generation = generation(target);
        var map = other.<Integer, Integer>memberMap("must-survive");
        for (int k = 0; k < 200; k++) map.put(k, k);
        // Interrupt one link just after preflight but before the placement notification.
        var cut = new java.util.concurrent.atomic.AtomicBoolean();
        target.node().membership().addListener(new io.fginc.legio.internal.cluster.MembershipListener() {
            @Override
            public void memberChanged(io.fginc.legio.internal.cluster.MemberRecord r) {
                if (r.uuid().equals(uuid)
                        && r.attributes().containsKey("legio.maintenance")
                        && cut.compareAndSet(false, true)) links.cut(target.localMember(), other.localMember());
            }
        });
        target.startMaintenance(uuid, generation);
        try {
            await(() -> target.node().partitions().copies().stream().anyMatch(c -> c.state() == ReplicaState.LEAVING));
            assertThrows(LegioException.class, () -> target.shutdownAfterMaintenance(uuid, generation));
            assertTrue(target.isReady());
        } finally {
            links.heal();
        }
        await(() -> target.maintenanceStatus().phase() == Phase.READY);
        target.shutdownAfterMaintenance(uuid, generation);
        for (int k = 0; k < 200; k++) assertEquals(k, map.get(k));
    }

    @Test
    void lostPeerInvalidatesReadyEvenWhenEnoughReplicasRemain() throws Exception {
        cluster(4);
        LegioNode a = nodes.getFirst();
        String uuid = a.localMember().uuid();
        long generation = generation(a);
        assertThrows(LegioException.class, () -> a.startMaintenance(uuid, generation - 1));
        assertThrows(LegioException.class, () -> a.shutdownAfterMaintenance(uuid, generation));
        a.startMaintenance(uuid, generation);
        assertThrows(LegioException.class, () -> a.shutdownAfterMaintenance(uuid, generation));
        await(() -> a.maintenanceStatus().phase() == Phase.READY);
        nodes.get(1).node().crash();
        assertThrows(LegioException.class, () -> a.shutdownAfterMaintenance(uuid, generation));
        assertTrue(a.isReady());
        assertEquals(Phase.BLOCKED, a.maintenanceStatus().phase());
        a.resumeMember(uuid, generation);
        a.resumeMember(uuid, generation);
        assertEquals(Phase.ACTIVE, a.maintenanceStatus().phase());
    }
}
