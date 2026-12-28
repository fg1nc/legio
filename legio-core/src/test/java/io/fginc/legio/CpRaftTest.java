package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.cp.CpMaps;
import io.fginc.legio.cp.CpStructures;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The CP subsystem's settings, and its Raft groups on three real nodes in this JVM. */
class CpRaftTest {

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "cp-" + UUID.randomUUID();

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
        started.clear();
    }

    @Test
    void cpMemberCountIsZeroOrAtLeastThree() {
        assertEquals(0, LegioConfig.builder().build().cpMemberCount());
        assertEquals(3, LegioConfig.builder().cpMemberCount(3).build().cpMemberCount());
        assertEquals(4, LegioConfig.builder().cpMemberCount(4).build().cpMemberCount());
        assertEquals(0, LegioConfig.builder().cpMemberCount(0).build().cpMemberCount());
        for (int bad : new int[] {-1, 1, 2}) {
            assertThrows(
                    IllegalArgumentException.class, () -> LegioConfig.builder().cpMemberCount(bad));
        }
        assertThrows(IllegalArgumentException.class, () -> LegioConfig.builder().cpSnapshotEntries(0));
    }

    @Test
    void theEnvironmentSetsTheCpSettings() {
        LegioConfig config = LegioConfig.builder()
                .environment(Map.of("LEGIO_CP_MEMBERS", " 5 ", "LEGIO_CP_SNAPSHOT_ENTRIES", "200"))
                .build();
        assertEquals(5, config.cpMemberCount());
        assertEquals(200, config.cpSnapshotEntries());
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder().environment(Map.of("LEGIO_CP_MEMBERS", "2")));
    }

    @Test
    void theEnvironmentFixesTheVoters() {
        LegioConfig config = LegioConfig.builder()
                .environment(Map.of("LEGIO_CP_VOTERS", " legio-0, legio-1,legio-2 ", "LEGIO_CP_MEMBERS", " "))
                .build();
        assertEquals(List.of("legio-0", "legio-1", "legio-2"), config.cpVoters());
        assertEquals(3, config.cpMemberCount());
        for (var refused : List.of(
                Map.of("LEGIO_CP_VOTERS", "a,b"),
                Map.of("LEGIO_CP_VOTERS", "a,b,b"),
                Map.of("LEGIO_CP_VOTERS", "a,b,c", "LEGIO_CP_MEMBERS", "3"))) {
            var error = assertThrows(
                    IllegalArgumentException.class, () -> LegioConfig.builder().environment(refused));
            assertTrue(error.getMessage().contains("LEGIO_CP_VOTERS"), error::getMessage);
        }
    }

    @Test
    void withoutCpMembersTheSubsystemIsOffAndHoldsNoGroup() {
        int[] ports = TestPorts.free(1);
        LegioNode node = start(ports[0], 0, ports);
        assertFalse(node.cp().enabled());
        assertEquals(List.of(), node.cp().groups());
    }

    @Test
    void threeCpMembersElectALeaderAndANewOneAfterItsCrash() {
        int[] ports = TestPorts.free(3);
        List<LegioNode> nodes = new CopyOnWriteArrayList<>(
                List.of(start(ports[0], 3, ports), start(ports[1], 3, ports), start(ports[2], 3, ports)));
        for (LegioNode n : nodes) {
            assertTrue(n.cp().enabled());
        }
        // The leader counts itself in the majority only once its own disk holds the entry (group
        // commit): its first entry may still be uncommitted when every member already knows it.
        CpGroupInfo first = await("a leader with its first entry committed", () -> {
            CpGroupInfo leading = leader(nodes, 0);
            return leading != null && leading.commitIndex() >= 1 ? leading : null;
        });
        assertEquals(3, first.members().size());
        assertTrue(first.commitIndex() >= 1, "the leader's first entry is committed: " + first);

        LegioNode crashed = nodes.stream()
                .filter(n -> n.localMember().equals(first.leader()))
                .findFirst()
                .orElseThrow();
        started.remove(crashed);
        nodes.remove(crashed);
        crashed.node().crash();

        CpGroupInfo second = await("a new leader", () -> leader(nodes, first.term()));
        assertTrue(second.commitIndex() >= first.commitIndex(), second.toString());
        assertFalse(second.leader().equals(first.leader()));
    }

    @Test
    void liteObserverCollectsRealVoterViewsWithoutASessionAndSeesTheNewLeader() {
        int[] ports = TestPorts.free(4);
        var nodes = new CopyOnWriteArrayList<>(
                List.of(start(ports[0], 3, ports), start(ports[1], 3, ports), start(ports[2], 3, ports)));
        var observer = LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .port(ports[3])
                .portAutoIncrement(false)
                .multicast(false)
                .liteMember(true)
                .banner(false)
                .seeds("127.0.0.1:" + ports[0])
                .build());
        started.add(observer);
        assertFalse(observer.cp().enabled());
        assertTrue(observer.cp().observe(false).join().samples().isEmpty());
        // The election itself appends a no-op. Wait for its commit before measuring telemetry.
        var first = await("a structures leader with its first entry committed", () -> {
            var leading = leader(nodes, CpStructures.GROUP, 0);
            return leading != null && leading.commitIndex() >= 1 ? leading : null;
        });
        var empty = await("three replies and a majority", () -> {
            var result = observer.cp().observe(true).join();
            if (result.samples().size() != 3) return null;
            return result.samples().stream()
                    .flatMap(s -> s.groups().stream())
                    .filter(g -> g.held() == 0 && g.contact() == CpSnapshot.Contact.RECENT)
                    .findFirst()
                    .orElse(null);
        });
        assertEquals(first.leader(), empty.info().leader());
        // A telemetry request did not append an entry to the log.
        assertEquals(first.commitIndex(), empty.info().commitIndex());

        var lock = nodes.getFirst().cp().lock("daily");
        lock.lock();
        try {
            lock.lock();
            assertEquals(
                    List.of(new CpSnapshot.HeldLock("daily", 2, 0)),
                    heldByLeader(observer).locks());
            lock.unlock();
            assertEquals(1, heldByLeader(observer).locks().getFirst().holds());
        } finally {
            lock.unlock();
        }
        assertEquals(0, heldByLeader(observer).held());

        var failed = nodes.stream()
                .filter(n -> n.localMember().equals(first.leader()))
                .findFirst()
                .orElseThrow();
        started.remove(failed);
        nodes.remove(failed);
        failed.node().crash();
        var second = await("another structures leader", () -> leader(nodes, CpStructures.GROUP, first.term()));
        var current = heldByLeader(observer);
        assertTrue(current.info().term() > first.term());
        assertEquals(second.leader(), current.info().leader());
        assertEquals(0, current.held());
    }

    private static CpSnapshot.Group heldByLeader(LegioNode observer) {
        return await(
                "lock observation on a leader",
                () -> observer.cp().observe(true).join().samples().stream()
                        .flatMap(s -> s.groups().stream())
                        .filter(g -> g.held() >= 0)
                        .findFirst()
                        .orElse(null));
    }

    @Test
    void unknownCommandsAreAbsentFromBothCpLogsAfterAFullRestart(@TempDir Path directory) {
        int[] ports = TestPorts.free(3);
        List<LegioNode> nodes = startPersistent(directory, ports);
        LegioNode client = nodes.getFirst();
        client.cp().<String, String>map("m").put("k", "before");
        assertEquals(1, client.cp().atomicLong("counter").incrementAndGet());

        // Unknown type in this version. All members run the same code.
        byte[] unknown = {0x7f};
        for (RaftGroup group : cpGroups(client)) {
            CompletionException failure = assertThrows(
                    CompletionException.class, () -> group.submit(unknown).join());
            assertTrue(failure.getCause() instanceof LegioException, failure.toString());
            assertTrue(failure.getCause().getMessage().contains("refused the command"), failure.toString());
            await("all copies applied " + group.name(), () -> leader(nodes, group.name(), 0));
        }

        assertCommandAbsent(nodes, unknown);

        // Stop every copy before reopening any. No live peer can supply the old state.
        stopAll();
        List<LegioNode> reopened = startPersistent(directory, ports);
        assertCommandAbsent(reopened, unknown);
        LegioNode reader = reopened.get(1);
        assertEquals("before", reader.cp().<String, String>map("m").get("k"));
        assertEquals(1, reader.cp().atomicLong("counter").get());
        assertEquals("before", reader.cp().<String, String>map("m").put("k", "after"));
        assertEquals(2, reader.cp().atomicLong("counter").incrementAndGet());
        assertEquals("after", reopened.getLast().cp().<String, String>map("m").get("k"));
        assertEquals(2, reopened.getLast().cp().atomicLong("counter").get());
    }

    private static void assertCommandAbsent(List<LegioNode> nodes, byte[] unknown) {
        for (LegioNode node : nodes) {
            for (RaftGroup group : cpGroups(node)) {
                var commands = RaftProbe.commands(group);
                assertFalse(commands.isEmpty(), group.name());
                assertTrue(commands.stream().noneMatch(entry -> Arrays.equals(unknown, entry.data())), group.name());
            }
        }
    }

    private static List<RaftGroup> cpGroups(LegioNode node) {
        var groups = (io.fginc.legio.raft.RaftService) node.node().raftGroups();
        return List.of(
                groups.group(CpMaps.GROUP, CpMaps::stateMachine),
                groups.group(CpStructures.GROUP, CpStructures::stateMachine));
    }

    private List<LegioNode> startPersistent(Path directory, int[] ports) {
        List<LegioNode> nodes = Arrays.stream(ports)
                .mapToObj(port -> start(directory, port, 3, ports))
                .toList();
        for (String name : List.of(CpMaps.GROUP, CpStructures.GROUP)) {
            await("a leader for " + name, () -> leader(nodes, name, 0));
        }
        return nodes;
    }

    private static CpGroupInfo leader(List<LegioNode> nodes, long term) {
        return leader(nodes, "metadata", term);
    }

    /** The group as its leader sees it, when every node follows a leader above {@code term}. */
    private static CpGroupInfo leader(List<LegioNode> nodes, String name, long term) {
        List<CpGroupInfo> groups = nodes.stream()
                .map(n -> n.cp().groups().stream()
                        .filter(g -> g.name().equals(name))
                        .findFirst())
                .flatMap(Optional::stream)
                .toList();
        Optional<CpGroupInfo> leading =
                groups.stream().filter(CpGroupInfo::leading).findFirst();
        if (groups.size() < nodes.size() || leading.isEmpty() || leading.get().term() <= term) {
            return null;
        }
        boolean agreed = groups.stream()
                .allMatch(g -> leading.get().leader().equals(g.leader())
                        && g.term() == leading.get().term()
                        && g.appliedIndex() >= leading.get().commitIndex());
        return agreed ? leading.get() : null;
    }

    private LegioNode start(int port, int cpMembers, int... seedPorts) {
        return start(null, port, cpMembers, seedPorts);
    }

    private LegioNode start(Path directory, int port, int cpMembers, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10))
                .cpMemberCount(cpMembers);
        if (directory != null) {
            // A persistent map enables the Raft journal in the same data directory.
            builder.persistentMaps("kept").persistenceDir(directory.resolve(Integer.toString(port)));
        }
        for (int seed : seedPorts) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static <T> T await(String what, Supplier<T> probe) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            T value = probe.get();
            if (value != null) {
                return value;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted");
            }
        }
        return fail("Timed out waiting for " + what);
    }
}
