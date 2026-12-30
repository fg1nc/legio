package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.cluster.CpAttribute;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.raft.ChainMachine;
import io.fginc.legio.raft.RaftProbe;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * The Raft groups of the CP subsystem on 3 CP members and 2 other members, over many seeds, with
 * the Raft safety properties checked every 50 ms of virtual time ({@link RaftCluster}): leader
 * crash, partitions with a minority leader, message loss and reordering, a lagging follower caught
 * up by snapshot, a CP member replaced, restarts on disk and in memory.
 */
class SimulatedRaftTest {

    private static final Duration WITHIN = Duration.ofSeconds(60);

    private static final UnaryOperator<Simulation.Builder> CP =
            b -> b.nodes(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(5)));

    /** Starts 5 nodes, waits for a leader of the group and for the 3 CP members to know it. */
    private static RaftCluster fiveNodes(Simulation sim) {
        RaftCluster cluster = new RaftCluster(sim);
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            nodes.add(cluster.start());
        }
        sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
        cluster.awaitLeader(WITHIN);
        cluster.await("3 CP members", () -> cluster.cpMembers().size() == 3, WITHIN);
        return cluster;
    }

    /** Submits {@code values} from the live nodes in turn, all at once; returns the acknowledged ones. */
    private static Set<Long> submitAll(RaftCluster cluster, List<Long> values, boolean mustSucceed) {
        List<SimNode> from = cluster.alive();
        List<CompletableFuture<byte[]>> futures = new ArrayList<>();
        for (int i = 0; i < values.size(); i++) {
            futures.add(cluster.submit(from.get(i % from.size()), values.get(i)));
        }
        cluster.await(
                "the submits end", () -> futures.stream().allMatch(CompletableFuture::isDone), Duration.ofSeconds(30));
        Set<Long> acknowledged = new HashSet<>();
        for (int i = 0; i < values.size(); i++) {
            try {
                futures.get(i).join();
                acknowledged.add(values.get(i));
            } catch (CompletionException e) {
                if (mustSucceed) {
                    throw e;
                }
                assertTrue(e.getCause() instanceof LegioException, e.toString());
            }
        }
        return acknowledged;
    }

    private static List<Long> range(long from, int count) {
        List<Long> values = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            values.add(from + i);
        }
        return values;
    }

    @Test
    void everyMemberWritesAndReadsThroughTheLeader() {
        Seeds.check(CP, sim -> {
            RaftCluster cluster = fiveNodes(sim);
            Set<Long> acknowledged = submitAll(cluster, range(1, 20), true);
            assertEquals(20, acknowledged.size());
            for (SimNode n : cluster.alive()) {
                List<Long> values = cluster.values(n);
                assertEquals(20, values.size(), "every command applied once: " + values);
                assertEquals(acknowledged, new HashSet<>(values));
            }
            for (SimNode n : cluster.others()) {
                assertEquals("NONE", RaftProbe.role(cluster.group(n)), n + " holds no copy");
                assertEquals(
                        Optional.of(cluster.leader().member()),
                        cluster.group(n).leader(),
                        n + " heard of the leader through its answers");
                cluster.await(
                        n + " knows the CP members",
                        () -> cluster.group(n).members().size() == 3,
                        WITHIN);
            }
            CpGroupInfo info = cluster.leader().cp().groups().stream()
                    .filter(g -> g.name().equals(RaftCluster.GROUP))
                    .findFirst()
                    .orElseThrow();
            assertTrue(info.leading());
            assertEquals(3, info.members().size());
            cluster.awaitConverged(WITHIN);
        });
    }

    @Test
    void aNewLeaderLosesNothingCommitted() {
        Seeds.check(CP, sim -> {
            RaftCluster cluster = fiveNodes(sim);
            Set<Long> acknowledged = new HashSet<>(submitAll(cluster, range(1, 10), true));
            SimNode old = cluster.leader();
            long oldTerm = RaftProbe.term(cluster.group(old));
            List<CompletableFuture<byte[]>> inFlight = new ArrayList<>();
            for (SimNode n : cluster.alive()) {
                if (n != old) {
                    inFlight.add(cluster.submit(n, 100 + inFlight.size()));
                }
            }
            cluster.crash(old);
            cluster.await(
                    "a new leader",
                    () -> cluster.leader() != null && RaftProbe.term(cluster.group(cluster.leader())) > oldTerm,
                    WITHIN);
            acknowledged.addAll(submitAll(cluster, range(200, 10), true));
            cluster.await(
                    "the submits in flight end",
                    () -> inFlight.stream().allMatch(CompletableFuture::isDone),
                    Duration.ofSeconds(30));
            for (int i = 0; i < inFlight.size(); i++) {
                if (!inFlight.get(i).isCompletedExceptionally()) {
                    acknowledged.add(100L + i);
                }
            }
            List<Long> values = cluster.values(cluster.alive().getFirst());
            assertTrue(values.containsAll(acknowledged), "acknowledged " + acknowledged + ", kept " + values);
        });
    }

    @Test
    void aMinorityLeaderCommitsNothing() {
        Seeds.check(CP, sim -> {
            RaftCluster cluster = fiveNodes(sim);
            submitAll(cluster, range(1, 5), true);
            SimNode old = cluster.leader();
            long oldTerm = RaftProbe.term(cluster.group(old));
            SimNode outsider = cluster.others().getFirst();
            List<SimNode> majority = new ArrayList<>(cluster.alive());
            majority.remove(old);
            majority.remove(outsider);
            sim.partition(List.of(old, outsider), majority);
            CompletableFuture<byte[]> lost = cluster.submit(outsider, 666);
            CompletableFuture<byte[]> lostOnLeader = cluster.submit(old, 667);
            cluster.await(
                    "a leader on the majority side",
                    () -> majority.stream()
                            .anyMatch(n ->
                                    RaftProbe.leading(cluster.group(n)) && RaftProbe.term(cluster.group(n)) > oldTerm),
                    WITHIN);
            CompletableFuture<byte[]> kept = cluster.submit(majority.getFirst(), 7);
            cluster.await("the minority submits fail", () -> lost.isDone() && lostOnLeader.isDone(), WITHIN);
            assertTrue(lost.isCompletedExceptionally(), "no commit without a majority");
            assertTrue(lostOnLeader.isCompletedExceptionally(), "no commit without a majority");
            assertFalse(RaftProbe.leading(cluster.group(old)), "the minority leader stepped down");
            cluster.result(kept, WITHIN);
            sim.heal();
            cluster.awaitConverged(WITHIN);
            List<Long> values = cluster.values(outsider);
            assertTrue(values.contains(7L), values.toString());
            assertFalse(values.contains(666L) || values.contains(667L), "minority writes lost: " + values);
        });
    }

    @Test
    void lossAndReorderingKeepTheLogsSafe() {
        // 5 % of every message lost, retries included: an operation may need several attempts, so the
        // operations get the default timeout instead of the 5 s of the other scenarios
        Seeds.check(
                b -> b.nodes(n -> n.cpMemberCount(3))
                        .lossRate(0.05)
                        .latency(Duration.ofMillis(1), Duration.ofMillis(40)),
                sim -> {
                    RaftCluster cluster = fiveNodes(sim);
                    Set<Long> acknowledged = new HashSet<>();
                    for (int round = 0; round < 3; round++) {
                        acknowledged.addAll(submitAll(cluster, range(round * 100L, 10), false));
                        cluster.run(Duration.ofMillis(500));
                    }
                    assertFalse(acknowledged.isEmpty());
                    cluster.awaitConverged(WITHIN);
                    List<Long> values = cluster.values(cluster.alive().getLast());
                    assertTrue(values.containsAll(acknowledged), "acknowledged " + acknowledged + ", kept " + values);
                });
    }

    @Test
    void aLaggingFollowerCatchesUpBySnapshot() {
        // a long suspicion timeout: the isolated follower stays a CP member instead of being replaced
        Seeds.check(
                b -> b.nodes(n -> n.cpMemberCount(3).cpSnapshotEntries(10).suspicionTimeout(Duration.ofMinutes(5))),
                sim -> {
                    RaftCluster cluster = fiveNodes(sim);
                    SimNode leader = cluster.leader();
                    SimNode follower = cluster.cpMembers().stream()
                            .filter(n -> n != leader)
                            .findFirst()
                            .orElseThrow();
                    submitAll(cluster, range(1, 3), true);
                    sim.network().isolate(follower.host());
                    List<SimNode> writers =
                            cluster.alive().stream().filter(n -> n != follower).toList();
                    List<CompletableFuture<byte[]>> futures = new ArrayList<>();
                    for (int i = 0; i < 40; i++) {
                        futures.add(cluster.submit(writers.get(i % writers.size()), 10 + i));
                    }
                    cluster.await(
                            "the submits end",
                            () -> futures.stream().allMatch(CompletableFuture::isDone),
                            Duration.ofSeconds(30));
                    futures.forEach(CompletableFuture::join);
                    long leaderSnapshot = RaftProbe.snapshotIndex(cluster.group(cluster.leader()));
                    assertTrue(
                            leaderSnapshot > RaftProbe.commitIndex(cluster.group(follower)),
                            "the leader cut its log past the follower");
                    sim.heal();
                    cluster.await(
                            "the follower installs a snapshot",
                            () -> RaftProbe.snapshotIndex(cluster.group(follower)) >= leaderSnapshot,
                            WITHIN);
                    cluster.awaitConverged(WITHIN);
                    assertEquals(43, cluster.values(follower).size());
                });
    }

    @Test
    void aDeadCpMemberIsReplacedByTheNextMember() {
        Seeds.check(CP, sim -> {
            RaftCluster cluster = fiveNodes(sim);
            submitAll(cluster, range(1, 5), true);
            SimNode leader = cluster.leader();
            SimNode victim = cluster.cpMembers().stream()
                    .filter(n -> n != leader)
                    .findFirst()
                    .orElseThrow();
            String victimId = RaftProbe.selfId(cluster.group(victim));
            List<SimNode> before = cluster.cpMembers();
            cluster.crash(victim);
            cluster.await(
                    "a replacement",
                    () -> {
                        SimNode l = cluster.leader();
                        if (l == null) {
                            return false;
                        }
                        List<String> peers = RaftProbe.peers(cluster.group(l));
                        return peers.size() == 3 && !peers.contains(victimId);
                    },
                    Duration.ofMinutes(2));
            List<SimNode> after = cluster.cpMembers();
            assertEquals(3, after.size());
            SimNode newcomer =
                    after.stream().filter(n -> !before.contains(n)).findFirst().orElseThrow();
            assertNotEquals(victim, newcomer);
            submitAll(cluster, range(100, 5), true);
            cluster.awaitConverged(WITHIN);
            assertEquals(10, cluster.values(newcomer).size());
        });
    }

    @Test
    void aCpMemberOnDiskRestartsAsTheSamePeer() {
        // an absolute directory: the simulated disk resolves paths that way on every system
        Seeds.check(
                b -> b.nodes(n -> n.cpMemberCount(3)
                        .operationTimeout(Duration.ofSeconds(5))
                        .persistentMaps("kept")
                        .persistenceDir(Path.of(Simulation.MAPS_DIR).toAbsolutePath())),
                sim -> {
                    RaftCluster cluster = fiveNodes(sim);
                    submitAll(cluster, range(1, 5), true);
                    SimNode leader = cluster.leader();
                    SimNode follower = cluster.cpMembers().stream()
                            .filter(n -> n != leader)
                            .findFirst()
                            .orElseThrow();
                    String id = RaftProbe.selfId(cluster.group(follower));
                    long term = RaftProbe.term(cluster.group(follower));
                    cluster.crash(follower);
                    submitAll(cluster, range(100, 5), true);
                    SimNode back = cluster.start(follower.host());
                    assertEquals(id, RaftProbe.selfId(cluster.group(back)), "same Raft id");
                    assertTrue(RaftProbe.term(cluster.group(back)) >= term, "term kept");
                    cluster.awaitConverged(WITHIN);
                    assertTrue(cluster.cpMembers().contains(back), "still a CP member");
                    assertEquals(10, cluster.values(back).size());
                });
    }

    @Test
    void cpMembersOnDiskAllRestartedUnderOtherUuidsAreTheSamePeers() {
        Seeds.check(
                b -> b.nodes(n -> n.cpMemberCount(3)
                        .operationTimeout(Duration.ofSeconds(5))
                        .persistentMaps("kept")
                        .persistenceDir(Path.of(Simulation.MAPS_DIR).toAbsolutePath())),
                sim -> {
                    RaftCluster cluster = new RaftCluster(sim);
                    List<SimNode> nodes = List.of(cluster.start(), cluster.start(), cluster.start());
                    sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
                    cluster.awaitLeader(WITHIN);
                    submitAll(cluster, range(1, 5), true);
                    Set<String> ids = new HashSet<>(RaftProbe.peers(cluster.group(cluster.leader())));
                    assertEquals(3, ids.size());

                    nodes.forEach(cluster::crash);
                    List<SimNode> back = nodes.stream()
                            .map(n -> cluster.register(sim.startAnew(n.host())))
                            .toList();
                    cluster.awaitLeader(WITHIN);
                    cluster.run(Duration.ofSeconds(20)); // the leader reviews its CP members several times
                    cluster.awaitConverged(WITHIN);
                    for (SimNode n : back) {
                        List<String> peers = RaftProbe.peers(cluster.group(n));
                        assertEquals(3, peers.size(), () -> "three CP members" + cluster.describe());
                        assertEquals(ids, new HashSet<>(peers), () -> "the same storages" + cluster.describe());
                    }

                    // every one of them counts: the group goes on without any one
                    submitAll(cluster, range(100, 5), true);
                    cluster.crash(cluster.leader());
                    cluster.awaitLeader(WITHIN);
                    submitAll(cluster, range(200, 5), true);
                    assertEquals(15, cluster.values(cluster.awaitLeader(WITHIN)).size());
                });
    }

    @Test
    void aCpMemberBackOnItsDiskShowsItsRaftIdFromTheFirstRecordTheOthersSee() {
        Seeds.check(
                b -> b.nodes(n -> n.cpMemberCount(3)
                        .operationTimeout(Duration.ofSeconds(5))
                        .persistentMaps("kept")
                        .persistenceDir(Path.of(Simulation.MAPS_DIR).toAbsolutePath())),
                sim -> {
                    RaftCluster cluster = fiveNodes(sim);
                    cluster.run(Duration.ofSeconds(5));
                    for (SimNode member : cluster.cpMembers()) {
                        String id = RaftProbe.selfId(cluster.group(member));
                        cluster.crash(member);
                        // no wait between its start and this look: a leader may review its CP members at any time
                        SimNode back = cluster.register(sim.startAnew(member.host()));
                        String uuid = back.member().uuid();
                        int seen = 0;
                        for (SimNode other : cluster.alive()) {
                            for (MemberRecord record : other.membership().records()) {
                                if (record.uuid().equals(uuid)) {
                                    seen++;
                                    assertEquals(
                                            Optional.of(id),
                                            CpAttribute.of(record).map(CpAttribute::raftId),
                                            () -> back + " as " + other + " sees it");
                                }
                            }
                        }
                        assertTrue(seen > 1, "seen by another member");
                        cluster.run(Duration.ofSeconds(20));
                    }
                });
    }

    @Test
    void aCpMemberInMemoryRestartsAsANewPeer() {
        Seeds.check(CP, sim -> {
            RaftCluster cluster = fiveNodes(sim);
            submitAll(cluster, range(1, 5), true);
            SimNode leader = cluster.leader();
            SimNode follower = cluster.cpMembers().stream()
                    .filter(n -> n != leader)
                    .findFirst()
                    .orElseThrow();
            String id = RaftProbe.selfId(cluster.group(follower));
            cluster.crash(follower);
            SimNode back = cluster.start(follower.host());
            assertNotEquals(id, RaftProbe.selfId(cluster.group(back)), "a new Raft id");
            cluster.await(
                    "the old peer removed",
                    () -> cluster.leader() != null
                            && !RaftProbe.peers(cluster.group(cluster.leader())).contains(id)
                            && RaftProbe.peers(cluster.group(cluster.leader())).size() == 3,
                    Duration.ofMinutes(2));
            submitAll(cluster, range(100, 5), true);
            cluster.awaitConverged(WITHIN);
            assertEquals(10, cluster.values(back).size());
        });
    }

    @Test
    void aCommandTheLeaderRefusesNeverEntersTheLog() {
        Seeds.check(CP, sim -> {
            RaftCluster cluster = fiveNodes(sim);
            submitAll(cluster, range(1, 3), true);
            long commit = RaftProbe.commitIndex(cluster.group(cluster.leader()));
            for (SimNode from : List.of(cluster.leader(), cluster.others().get(0))) {
                CompletableFuture<byte[]> sent = cluster.group(from).submit(new byte[] {(byte) 0x7F});
                CompletionException e = assertThrows(CompletionException.class, () -> cluster.result(sent, WITHIN));
                assertTrue(e.getCause() instanceof LegioException, e.toString());
                assertTrue(e.getCause().getMessage().contains("refused the command"), e.toString());
            }
            assertEquals(commit, RaftProbe.commitIndex(cluster.group(cluster.leader())), "nothing appended");
            submitAll(cluster, range(10, 3), true);
            cluster.awaitConverged(WITHIN);
            assertEquals(6, cluster.values(cluster.others().get(0)).size());
        });
    }

    @Test
    void anEntryNoCopyAcceptsIsSkippedTheSameEverywhereEvenAfterARestart() {
        Seeds.check(
                b -> b.nodes(n -> n.cpMemberCount(3)
                        .operationTimeout(Duration.ofSeconds(5))
                        .persistentMaps("kept")
                        .persistenceDir(Path.of(Simulation.MAPS_DIR).toAbsolutePath())),
                sim -> {
                    RaftCluster cluster = fiveNodes(sim);
                    submitAll(cluster, range(1, 3), true);
                    // a leader that does not check appends it: every copy meets it in its log
                    cluster.oracle().unchecked(true);
                    CompletableFuture<byte[]> sent =
                            cluster.group(cluster.leader()).submit(new byte[] {(byte) 0x7F});
                    cluster.oracle().unchecked(false);
                    CompletionException e = assertThrows(CompletionException.class, () -> cluster.result(sent, WITHIN));
                    assertTrue(e.getCause().getMessage().contains("refused the command"), e.toString());
                    submitAll(cluster, range(10, 3), true);
                    cluster.awaitConverged(WITHIN);

                    // a copy that reads the entry again from its disk skips it again
                    SimNode leader = cluster.leader();
                    SimNode follower = cluster.cpMembers().stream()
                            .filter(n -> n != leader)
                            .findFirst()
                            .orElseThrow();
                    cluster.crash(follower);
                    SimNode back = cluster.start(follower.host());
                    submitAll(cluster, range(20, 3), true);
                    cluster.awaitConverged(WITHIN);
                    assertEquals(List.of(1L, 2L, 3L, 10L, 11L, 12L, 20L, 21L, 22L), sorted(cluster.values(back)));
                });
    }

    @Test
    void aCommandThatFailsInApplyIsAnsweredWithTheFailureAndTheGroupGoesOnEverywhere() {
        Seeds.check(
                b -> b.nodes(n -> n.cpMemberCount(3)
                        .operationTimeout(Duration.ofSeconds(5))
                        .persistentMaps("kept")
                        .persistenceDir(Path.of(Simulation.MAPS_DIR).toAbsolutePath())),
                sim -> {
                    RaftCluster cluster = fiveNodes(sim);
                    submitAll(cluster, range(1, 3), true);
                    for (SimNode from :
                            List.of(cluster.leader(), cluster.others().get(0))) {
                        CompletableFuture<byte[]> sent = cluster.submit(from, ChainMachine.FAILS);
                        CompletionException e =
                                assertThrows(CompletionException.class, () -> cluster.result(sent, WITHIN));
                        assertTrue(e.getCause() instanceof LegioException, e.toString());
                        assertTrue(e.getCause().getMessage().contains("failed to apply the command"), e.toString());
                    }
                    submitAll(cluster, range(10, 3), true);
                    cluster.awaitConverged(WITHIN);
                    List<Long> expected = List.of(ChainMachine.FAILS, ChainMachine.FAILS, 1L, 2L, 3L, 10L, 11L, 12L);
                    assertEquals(expected, sorted(cluster.values(cluster.leader())));

                    // a copy that replays the entry from its disk meets the same failure and goes on
                    SimNode leader = cluster.leader();
                    SimNode follower = cluster.cpMembers().stream()
                            .filter(n -> n != leader)
                            .findFirst()
                            .orElseThrow();
                    cluster.crash(follower);
                    SimNode back = cluster.start(follower.host());
                    submitAll(cluster, range(20, 3), true);
                    cluster.awaitConverged(WITHIN);
                    assertTrue(cluster.cpMembers().contains(back), "the restarted copy is a CP member");
                    assertEquals(
                            List.of(ChainMachine.FAILS, ChainMachine.FAILS, 1L, 2L, 3L, 10L, 11L, 12L, 20L, 21L, 22L),
                            sorted(cluster.values(back)));
                });
    }

    private static List<Long> sorted(List<Long> values) {
        return values.stream().sorted().toList();
    }
}
