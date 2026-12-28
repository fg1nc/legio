package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.FencedLock;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.raft.RaftProbe;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * How the CP groups form, over many seeds, with the Raft safety properties checked as in {@link
 * SimulatedRaftTest}: one formation whatever the start, and none on the side of a partition that
 * holds at least as many data members as there are CP members but no CP member, even with a member
 * restarted or a newcomer there.
 */
class SimulatedCpFormationTest {

    private static final Duration WITHIN = Duration.ofSeconds(60);

    private static final UnaryOperator<Simulation.Builder> CP =
            b -> b.nodes(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(5)));

    // The restarted member retains the formation on disk.
    private static final UnaryOperator<Simulation.Builder> PERSISTENT_CP = b -> b.nodes(n -> n.cpMemberCount(3)
            .operationTimeout(Duration.ofSeconds(5))
            .persistentMaps("kept")
            .persistenceDir(Path.of(Simulation.MAPS_DIR).toAbsolutePath()));

    /** Starts {@code count} nodes one after the other; waits for a leader and for every member to know the formation. */
    private static RaftCluster cluster(Simulation sim, int count) {
        RaftCluster cluster = new RaftCluster(sim);
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            nodes.add(cluster.start());
        }
        sim.awaitMembers(count, nodes.toArray(SimNode[]::new));
        awaitFormed(cluster);
        return cluster;
    }

    /** Waits for a leader with 3 CP members, then a few seconds for the others to hear of the formation. */
    private static void awaitFormed(RaftCluster cluster) {
        cluster.awaitLeader(WITHIN);
        cluster.await("3 CP members", () -> cluster.cpMembers().size() == 3, WITHIN);
        cluster.run(Duration.ofSeconds(5));
    }

    /** Waits for every live member to know the leader's formation; every copy then holds the same members. */
    private static void assertOneFormation(RaftCluster cluster) {
        String formation = RaftProbe.formation(cluster.group(cluster.awaitLeader(WITHIN)));
        cluster.await(
                "every member knows the formation " + formation,
                () -> cluster.alive().stream().allMatch(n -> formation.equals(RaftProbe.formation(cluster.group(n)))),
                WITHIN);
        Set<List<String>> configurations = new HashSet<>();
        for (SimNode n : cluster.alive()) {
            List<String> peers = RaftProbe.peers(cluster.group(n));
            if (!peers.isEmpty()) {
                configurations.add(peers.stream().sorted().toList());
            }
        }
        assertEquals(1, configurations.size(), "one configuration: " + configurations + cluster.describe());
    }

    /**
     * Healing restores packet delivery. The CP replicas can already agree while a client still
     * has no forwarding target. Wait for discovery separately from the five-second operation
     * deadline, keeping the Raft safety checks active throughout.
     */
    private static void healAndAwaitRediscovery(RaftCluster cluster, List<SimNode> cp, List<SimNode> others) {
        cluster.sim().heal();
        cluster.awaitConverged(WITHIN);
        var original = cp.stream().map(SimNode::member).toList();
        cluster.await(
                "every client rediscovers at least one original CP member",
                () -> others.stream()
                        .allMatch(client ->
                                cluster.group(client).members().stream().anyMatch(original::contains)),
                WITHIN);
    }

    /**
     * Cuts the CP members from the others for a minute: the other side must not elect a leader nor
     * commit anything, then everybody uses the one formation after the heal.
     */
    private static void cutOffTheCpMembers(RaftCluster cluster, List<SimNode> others) {
        Simulation sim = cluster.sim();
        List<SimNode> cp = cluster.cpMembers();
        assertEquals(3, cp.size());
        cluster.result(cluster.submit(cp.getFirst(), 1), WITHIN);
        sim.partition(cp, others);
        cluster.run(WITHIN);
        for (SimNode n : others) {
            assertFalse(RaftProbe.leading(cluster.group(n)), n + " leads on the side without CP member");
            assertEquals(List.of(), RaftProbe.peers(cluster.group(n)), n + " formed groups of its own");
            assertNotNull(RaftProbe.formation(cluster.group(n)), n + " forgot the formation");
        }
        CompletableFuture<byte[]> cutOff = cluster.submit(others.getFirst(), 2);
        cluster.await("the submit without CP member ends", cutOff::isDone, WITHIN);
        CompletionException failure = assertThrows(CompletionException.class, cutOff::join);
        assertTrue(failure.getCause() instanceof LegioException, failure.toString());

        healAndAwaitRediscovery(cluster, cp, others);
        cluster.result(cluster.submit(others.getLast(), 3), WITHIN);
        cluster.awaitConverged(WITHIN);
        assertOneFormation(cluster);
        List<Long> values = cluster.values(others.getFirst());
        assertTrue(values.contains(1L) && values.contains(3L) && !values.contains(2L), values.toString());
    }

    @Test
    void membersStartedTogetherFormOnce() {
        Seeds.check(CP, sim -> {
            RaftCluster cluster = new RaftCluster(sim);
            List<SimNode> nodes = sim.startTogether(5);
            // the group is registered right after the start, as the node's wiring does on each member
            nodes.forEach(cluster::register);
            sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
            awaitFormed(cluster);
            assertOneFormation(cluster);
            assertEquals(2, cluster.others().size());
        });
    }

    @Test
    void theOtherHalfOfACutNeverFormsItsOwnGroups() {
        Seeds.check(CP, sim -> {
            RaftCluster cluster = cluster(sim, 6);
            cutOffTheCpMembers(cluster, cluster.others());
        });
    }

    @Test
    void theOtherHalfOfACutNeitherGrantsAHeldLockNorWritesACpMap() {
        Seeds.check(CP, sim -> {
            RaftCluster cluster = cluster(sim, 6);
            List<SimNode> cp = cluster.cpMembers();
            List<SimNode> others = cluster.others();
            long fence = cp.getFirst().cp().lock("l").lock();
            assertTrue(fence != FencedLock.INVALID_FENCE);
            cp.getFirst().cp().<String, Long>map("m").put("k", 1L);
            sim.partition(cp, others);
            cluster.run(WITHIN);
            CompletableFuture<Long> stolen = new CompletableFuture<>();
            others.getFirst().run("thief", () -> {
                try {
                    stolen.complete(others.getFirst().cp().lock("l").tryLock(Duration.ofSeconds(20)));
                } catch (RuntimeException e) {
                    stolen.completeExceptionally(e);
                }
            });
            CompletableFuture<Long> overwritten = new CompletableFuture<>();
            others.getLast().run("writer", () -> {
                try {
                    overwritten.complete(
                            others.getLast().cp().<String, Long>map("m").put("k", 2L));
                } catch (RuntimeException e) {
                    overwritten.completeExceptionally(e);
                }
            });
            cluster.await("the attempts end", () -> stolen.isDone() && overwritten.isDone(), Duration.ofMinutes(2));
            assertTrue(overwritten.isCompletedExceptionally(), "CP map written on the side without CP member");
            assertTrue(
                    stolen.isCompletedExceptionally() || stolen.join() == FencedLock.INVALID_FENCE,
                    () -> "lock l held with fence " + fence + " on the CP side, granted on the other side: "
                            + stolen.join() + cluster.describe());
            healAndAwaitRediscovery(cluster, cp, others);
            assertOneFormation(cluster);
            assertTrue(others.getLast().cp().lock("l").isLocked(), "still held by the CP side");
            assertEquals(1L, others.getLast().cp().<String, Long>map("m").get("k"));
        });
    }

    @Test
    void aRestartedMemberAndANewcomerOnTheOtherSideNeverFormEither() {
        Seeds.check(PERSISTENT_CP, SimulatedCpFormationTest::restartAndJoinDuringCut);
    }

    @Test
    void newcomerRediscoversCpMembersBeforeSubmittingAfterHeal() {
        // The first sync with a CP member arrives at the five-second operation deadline.
        Seeds.runOne(26935526092613L, PERSISTENT_CP, SimulatedCpFormationTest::restartAndJoinDuringCut);
    }

    private static void restartAndJoinDuringCut(Simulation sim) {
        RaftCluster cluster = cluster(sim, 6);
        List<SimNode> cp = cluster.cpMembers();
        List<SimNode> others = new ArrayList<>(cluster.others());
        String newcomer = "newcomer";
        sim.partition(cp, others);
        sim.network().partition(cp.stream().map(SimNode::host).toList(), List.of(newcomer));
        SimNode restarted = others.removeFirst();
        cluster.crash(restarted);
        others.add(cluster.start(restarted.host()));
        SimNode joining = cluster.start(newcomer);
        others.add(joining);
        sim.awaitMembers(4, others.toArray(SimNode[]::new));
        cluster.run(WITHIN);
        for (SimNode n : others) {
            assertFalse(RaftProbe.leading(cluster.group(n)), n + " leads on the side without CP member");
            assertEquals(List.of(), RaftProbe.peers(cluster.group(n)), n + " formed groups of its own");
        }
        healAndAwaitRediscovery(cluster, cp, others);
        cluster.result(cluster.submit(joining, 7), WITHIN);
        assertOneFormation(cluster);
        assertEquals(List.of(7L), cluster.values(joining));
    }
}
