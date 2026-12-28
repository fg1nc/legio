package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.partition.PartitionMessages.Claim;
import io.fginc.legio.internal.partition.PartitionMessages.Pull;
import io.fginc.legio.raft.LogEntry;
import io.fginc.legio.raft.Peer;
import io.fginc.legio.raft.RaftMessages.AppendRequest;
import io.fginc.legio.raft.RaftMessages.AppendResponse;
import io.fginc.legio.raft.RaftMessages.SnapshotRequest;
import io.fginc.legio.raft.RaftMessages.SnapshotResponse;
import io.fginc.legio.raft.RaftMessages.VoteRequest;
import io.fginc.legio.raft.RaftMessages.VoteResponse;
import io.fginc.legio.raft.RaftProbe;
import io.fginc.legio.spi.Message;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * Messages a faulty or forged peer sends: terms and epochs near {@link Long#MAX_VALUE}, a partition
 * that does not exist. The members refuse them and go on electing leaders and taking new epochs.
 */
class SimulatedForgedMessagesTest {

    private static final Duration WITHIN = Duration.ofSeconds(60);

    private static final UnaryOperator<Simulation.Builder> CP =
            b -> b.nodes(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(5)));

    private static Message send(Simulation sim, SimNode from, SimNode to, Message message) {
        CompletableFuture<Message> answer =
                from.node().messenger().request(to.member().address(), message, Duration.ofSeconds(2));
        sim.await("an answer", answer::isDone, WITHIN);
        return answer.handle((m, e) -> m).join();
    }

    @Test
    void aTermNearTheLimitIsRefusedAndElectionsGoOn() {
        Seeds.check(CP, termRejectionAndElection());
    }

    @Test
    void aFollowerCatchesUpBeforeTermRejectionAtSeed66() {
        Seeds.runOne(66, CP, termRejectionAndElection());
    }

    @Test
    void aConfigurationEntryThatCannotBeReadIsRefusedAndTheLogsStayAlike() {
        Seeds.seeds(10)
                .forEach(seed -> Seeds.runOne(seed, CP, sim -> {
                    RaftCluster cluster = new RaftCluster(sim);
                    List<SimNode> nodes = new ArrayList<>();
                    for (int i = 0; i < 5; i++) {
                        nodes.add(cluster.start());
                    }
                    sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
                    cluster.awaitLeader(WITHIN);
                    cluster.await("3 CP members", () -> cluster.cpMembers().size() == 3, WITHIN);
                    cluster.result(cluster.submit(cluster.leader(), 1), WITHIN);
                    SimNode leader = cluster.leader();
                    SimNode follower = cluster.cpMembers().stream()
                            .filter(n -> n != leader)
                            .findFirst()
                            .orElseThrow();
                    cluster.await(
                            "the follower holds the leader's log",
                            () -> RaftProbe.lastIndex(cluster.group(follower))
                                    == RaftProbe.lastIndex(cluster.group(leader)),
                            WITHIN);
                    long term = RaftProbe.term(cluster.group(leader));
                    long last = RaftProbe.lastIndex(cluster.group(follower));
                    Peer posing = new Peer(RaftProbe.selfId(cluster.group(leader)), leader.member());
                    LogEntry unreadable = new LogEntry(term, 0, LogEntry.CONFIG, new byte[] {0x7F, 0, 0, 0});
                    Message append = send(
                            sim,
                            cluster.others().get(0),
                            follower,
                            new AppendRequest(
                                    RaftCluster.GROUP,
                                    RaftProbe.formation(cluster.group(follower)),
                                    RaftProbe.selfId(cluster.group(follower)),
                                    posing,
                                    term,
                                    last,
                                    RaftProbe.lastTerm(cluster.group(follower)),
                                    List.of(unreadable),
                                    0,
                                    0));
                    assertTrue(append instanceof AppendResponse r && r.index() == -1, "refused: " + append);
                    assertEquals(last, RaftProbe.lastIndex(cluster.group(follower)), "nothing appended");

                    for (long v = 2; v <= 4; v++) {
                        cluster.result(cluster.submit(cluster.alive().get((int) v % 5), v), WITHIN);
                    }
                    cluster.awaitConverged(WITHIN);
                    assertEquals(List.of(1L, 2L, 3L, 4L), cluster.values(follower));
                    cluster.check();
                }));
    }

    private static Seeds.Scenario termRejectionAndElection() {
        return sim -> {
            RaftCluster cluster = new RaftCluster(sim);
            List<SimNode> nodes = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                nodes.add(cluster.start());
            }
            sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
            cluster.awaitLeader(WITHIN);
            cluster.await("3 CP members", () -> cluster.cpMembers().size() == 3, WITHIN);
            SimNode leader = cluster.leader();
            SimNode follower = cluster.cpMembers().stream()
                    .filter(n -> n != leader)
                    .findFirst()
                    .orElseThrow();
            // A majority can elect the leader before this follower hears about its term.
            // Observe the follower only once it has caught up with that legitimate election.
            long before = RaftProbe.term(cluster.group(leader));
            cluster.await(
                    "the follower knows the elected term",
                    () -> RaftProbe.term(cluster.group(follower)) == before,
                    WITHIN);
            SimNode forger = cluster.others().get(0);
            String boot = RaftProbe.formation(cluster.group(follower));
            String to = RaftProbe.selfId(cluster.group(follower));
            Peer posing = new Peer(RaftProbe.selfId(cluster.group(leader)), leader.member());

            Message append = send(
                    sim,
                    forger,
                    follower,
                    new AppendRequest(RaftCluster.GROUP, boot, to, posing, Long.MAX_VALUE, 0, 0, List.of(), 0, 0));
            assertEquals(new AppendResponse(before, false, -1, 0), append);
            Message vote = send(
                    sim,
                    forger,
                    follower,
                    new VoteRequest(
                            RaftCluster.GROUP,
                            boot,
                            to,
                            posing,
                            Long.MAX_VALUE,
                            Long.MAX_VALUE,
                            Long.MAX_VALUE,
                            false));
            assertEquals(new VoteResponse(before, false), vote);
            Message snapshot = send(
                    sim,
                    forger,
                    follower,
                    new SnapshotRequest(
                            RaftCluster.GROUP,
                            boot,
                            to,
                            posing,
                            Long.MAX_VALUE,
                            1,
                            1,
                            0,
                            List.of(),
                            0,
                            new byte[0],
                            true));
            assertEquals(new SnapshotResponse(before, -1), snapshot);
            assertTrue(
                    RaftProbe.term(cluster.group(follower)) < Long.MAX_VALUE / 2,
                    "the follower took no forged term: " + RaftProbe.term(cluster.group(follower)));
            assertEquals(before, RaftProbe.term(cluster.group(follower)));

            // the leader dies: the others elect a new one and commit
            cluster.crash(leader);
            cluster.awaitLeader(WITHIN);
            CompletableFuture<byte[]> sent = cluster.submit(cluster.alive().get(0), 7);
            cluster.result(sent, WITHIN);
            assertTrue(RaftProbe.term(cluster.group(cluster.leader())) > before, "a new term");
            cluster.check();
        };
    }

    @Test
    void anEpochNearTheLimitOrAPartitionOutOfRangeIsRefused() {
        Seeds.check(b -> b, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<Integer, Integer> map = a.map("m");
            for (int i = 0; i < 50; i++) {
                map.set(i, i);
            }
            int partition = 3;
            long before = b.node().partitions().epoch(partition);
            assertTrue(send(sim, a, b, new Claim(partition, Long.MAX_VALUE)) instanceof Failure);
            assertTrue(
                    send(sim, a, b, new Pull(partition, Long.MAX_VALUE, 0, 0, new byte[0], false)) instanceof Failure);
            assertTrue(send(sim, a, b, new Claim(1 << 30, 1)) instanceof Failure);
            assertTrue(send(sim, a, b, new Pull(-1, 1, 0, 0, new byte[0], false)) instanceof Failure);
            assertEquals(before, b.node().partitions().epoch(partition), "no forged epoch taken");
            for (int i = 0; i < 50; i++) {
                assertEquals(i, map.get(i));
            }
        });
    }
}
