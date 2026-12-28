package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.raft.RaftProbe;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/**
 * A CP member whose disk fails while it writes its Raft state stops for good: it no longer votes,
 * acknowledges or leads, its groups say {@code FAILED}, and the other CP members go on without it.
 * Over many seeds, with the Raft safety properties checked as in {@link SimulatedRaftTest}.
 */
class SimulatedRaftStorageFailureTest {

    private static final Duration WITHIN = Duration.ofSeconds(60);

    /** Starts {@code count} nodes on disk with {@code cp} CP members; waits for a leader. */
    private static RaftCluster cluster(Simulation sim, int count, int cp) {
        RaftCluster cluster = new RaftCluster(sim);
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            nodes.add(cluster.start());
        }
        sim.awaitMembers(count, nodes.toArray(SimNode[]::new));
        cluster.awaitLeader(WITHIN);
        cluster.await(cp + " CP members", () -> cluster.cpMembers().size() == cp, WITHIN);
        return cluster;
    }

    private static Simulation.Builder onDisk(Simulation.Builder b, int cp) {
        return b.nodes(n -> n.cpMemberCount(cp)
                .operationTimeout(Duration.ofSeconds(10))
                .persistentMaps("kept")
                .persistenceDir(Path.of(Simulation.MAPS_DIR).toAbsolutePath()));
    }

    private static void submitAll(RaftCluster cluster, SimNode from, long first, int count) {
        List<CompletableFuture<byte[]>> futures = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            futures.add(cluster.submit(from, first + i));
        }
        cluster.await("the submits end", () -> futures.stream().allMatch(CompletableFuture::isDone), WITHIN);
        futures.forEach(CompletableFuture::join);
    }

    /** {@code node} failed, and stays so: no role, no vote, no leadership, whatever happens next. */
    private static void assertStopped(RaftCluster cluster, SimNode node) {
        assertEquals("FAILED", RaftProbe.role(cluster.group(node)), node + cluster.describe());
        assertFalse(RaftProbe.leading(cluster.group(node)));
    }

    @Test
    void aFollowerWhoseDiskFailsStopsAndTheOthersGoOn() {
        Seeds.check(b -> onDisk(b, 3), sim -> {
            RaftCluster cluster = cluster(sim, 4, 3);
            SimNode leader = cluster.leader();
            SimNode follower = cluster.cpMembers().stream()
                    .filter(n -> n != leader)
                    .findFirst()
                    .orElseThrow();
            submitAll(cluster, leader, 1, 3);
            sim.disk(follower.host()).failAfter(0);
            submitAll(cluster, leader, 10, 5);
            cluster.await("the follower stops", () -> "FAILED".equals(RaftProbe.role(cluster.group(follower))), WITHIN);
            long term = RaftProbe.term(cluster.group(follower));
            long commit = RaftProbe.commitIndex(cluster.group(follower));
            submitAll(cluster, cluster.others().getFirst(), 20, 5);
            cluster.run(Duration.ofSeconds(10));
            assertStopped(cluster, follower);
            assertEquals(term, RaftProbe.term(cluster.group(follower)), "a stopped member takes no part");
            assertEquals(commit, RaftProbe.commitIndex(cluster.group(follower)), "a stopped member takes no part");
            assertEquals(13, cluster.values(cluster.leader()).size());
        });
    }

    @Test
    void aLeaderWhoseDiskFailsStepsDownForGood() {
        Seeds.check(b -> onDisk(b, 3), sim -> {
            RaftCluster cluster = cluster(sim, 4, 3);
            SimNode leader = cluster.leader();
            submitAll(cluster, leader, 1, 3);
            sim.disk(leader.host()).failAfter(0);
            // the leader cannot keep the command: it fails there, and the operation tries the next leader
            submitAll(cluster, cluster.others().getFirst(), 10, 5);
            assertStopped(cluster, leader);
            cluster.await("another leader", () -> cluster.leader() != null && cluster.leader() != leader, WITHIN);
            cluster.run(Duration.ofSeconds(10));
            assertStopped(cluster, leader);
            List<Long> values = cluster.values(cluster.leader());
            assertTrue(values.containsAll(List.of(1L, 2L, 3L, 10L, 11L, 12L, 13L, 14L)), values.toString());
        });
    }

    @Test
    void aCpMemberThatCannotKeepItsVoteStops() {
        // 5 CP members: the leader crashed and the stopped member leave 3, a majority
        Seeds.check(b -> onDisk(b, 5), sim -> {
            RaftCluster cluster = cluster(sim, 5, 5);
            SimNode leader = cluster.leader();
            submitAll(cluster, leader, 1, 3);
            List<SimNode> followers =
                    cluster.cpMembers().stream().filter(n -> n != leader).toList();
            SimNode victim = followers.getFirst();
            // its next write is a vote, its own or for another candidate, once the leader is gone
            sim.disk(victim.host()).failAfter(0);
            cluster.crash(leader);
            cluster.await("a new leader", () -> cluster.leader() != null && cluster.leader() != victim, WITHIN);
            cluster.await("the member stops", () -> "FAILED".equals(RaftProbe.role(cluster.group(victim))), WITHIN);
            long term = RaftProbe.term(cluster.group(cluster.leader()));
            submitAll(cluster, followers.getLast(), 10, 3);
            cluster.run(Duration.ofSeconds(10));
            assertStopped(cluster, victim);
            assertNotEquals(victim, cluster.leader());
            assertEquals(term, RaftProbe.term(cluster.group(cluster.leader())), "the stopped member disturbs nobody");
            assertEquals(6, cluster.values(cluster.leader()).size());
        });
    }
}
