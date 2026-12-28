package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import io.fginc.legio.spi.StateMachine;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/**
 * A group whose state takes many snapshot chunks, under steady load with a snapshot every 100
 * entries: a healthy follower keeps up by entries, never by a snapshot, and a follower left behind
 * gets one snapshot to its end while the load goes on, instead of a transfer that starts over with
 * each new snapshot.
 */
class SimulatedRaftCatchUpTest {

    private static final String GROUP = "catch-up";

    /** State of {@value} bytes: 32 chunks of 64 KiB. */
    private static final int STATE_BYTES = 2_000_000;

    /** A count of the commands applied, padded to {@link #STATE_BYTES}; counts the snapshots installed. */
    private static final class Big implements StateMachine {
        private final AtomicInteger installs;
        private long count;

        Big(AtomicInteger installs) {
            this.installs = installs;
        }

        @Override
        public byte[] apply(long index, long time, byte[] command) {
            count++;
            return new byte[0];
        }

        @Override
        public void check(byte[] command) {}

        @Override
        public byte[] query(byte[] query) {
            return ByteBuffer.allocate(8).putLong(count).array();
        }

        @Override
        public Supplier<byte[]> captureSnapshot() {
            long captured = count;
            return () -> ByteBuffer.allocate(STATE_BYTES).putLong(captured).array();
        }

        @Override
        public void restore(byte[] snapshot) {
            if (snapshot.length >= 8) {
                installs.incrementAndGet();
                count = ByteBuffer.wrap(snapshot).getLong();
            }
        }
    }

    private record Group(SimNode node, RaftGroup group) {}

    private static List<Group> threeCopies(Simulation sim, AtomicInteger installs) {
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            nodes.add(sim.start());
        }
        sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
        List<Group> groups = nodes.stream()
                .map(n -> new Group(n, n.raftGroups().group(GROUP, () -> new Big(installs))))
                .toList();
        sim.await(
                "a leader", () -> groups.stream().anyMatch(g -> RaftProbe.leading(g.group())), Duration.ofSeconds(60));
        sim.await(
                "3 CP members",
                () -> groups.stream().allMatch(g -> RaftProbe.peers(g.group()).size() == 3),
                Duration.ofSeconds(60));
        return groups;
    }

    private static Group leader(List<Group> groups) {
        return groups.stream()
                .filter(g -> RaftProbe.leading(g.group()))
                .findFirst()
                .orElseThrow();
    }

    /** Submits 2 commands a millisecond on the leader for {@code millis}; returns their futures. */
    private static List<CompletableFuture<byte[]>> load(Simulation sim, RaftGroup leader, int millis) {
        List<CompletableFuture<byte[]>> sent = new ArrayList<>();
        for (int ms = 0; ms < millis; ms++) {
            sent.add(leader.submit(new byte[8]));
            sent.add(leader.submit(new byte[8]));
            sim.runFor(Duration.ofMillis(1));
        }
        return sent;
    }

    private static void allAnswered(Simulation sim, List<CompletableFuture<byte[]>> sent) {
        sim.await(
                "every command answered",
                () -> sent.stream().allMatch(CompletableFuture::isDone),
                Duration.ofSeconds(60));
        assertEquals(
                0,
                sent.stream()
                        .filter(CompletableFuture::isCompletedExceptionally)
                        .count(),
                "failed commands");
    }

    private static final java.util.function.UnaryOperator<Simulation.Builder> SETUP =
            b -> b.nodes(n -> n.cpMemberCount(3).cpSnapshotEntries(100).operationTimeout(Duration.ofSeconds(60)));

    @Test
    void healthyFollowersKeepUpByEntriesUnderSteadyLoad() {
        Seeds.seeds(5)
                .forEach(seed -> Seeds.runOne(seed, SETUP, sim -> {
                    AtomicInteger installs = new AtomicInteger();
                    List<Group> groups = threeCopies(sim, installs);
                    Group leader = leader(groups);
                    List<CompletableFuture<byte[]>> sent = load(sim, leader.group(), 2_000);
                    long commit = RaftProbe.commitIndex(leader.group());
                    for (Group g : groups) {
                        assertTrue(
                                RaftProbe.lastApplied(g.group()) >= commit - 100,
                                g.node() + " applied " + RaftProbe.lastApplied(g.group()) + " of " + commit
                                        + " under load");
                    }
                    allAnswered(sim, sent);
                    assertEquals(0, installs.get(), "snapshots installed on healthy followers");
                }));
    }

    @Test
    void aFollowerLeftBehindGetsOneWholeSnapshotWhileTheLoadGoesOn() {
        Seeds.seeds(5)
                .forEach(seed -> Seeds.runOne(seed, SETUP, sim -> {
                    AtomicInteger installs = new AtomicInteger();
                    List<Group> groups = threeCopies(sim, installs);
                    Group leader = leader(groups);
                    Group behind =
                            groups.stream().filter(g -> g != leader).findFirst().orElseThrow();
                    sim.network().isolate(behind.node().host());
                    List<CompletableFuture<byte[]>> sent = new ArrayList<>(load(sim, leader.group(), 500));
                    sim.heal();
                    long healed = RaftProbe.commitIndex(leader.group());
                    sent.addAll(load(sim, leader.group(), 3_000));
                    long commit = RaftProbe.commitIndex(leader.group());
                    assertTrue(installs.get() >= 1, "a snapshot was installed");
                    assertTrue(installs.get() <= 2, installs.get() + " snapshots installed: transfers started over");
                    assertTrue(
                            RaftProbe.lastApplied(behind.group()) >= commit - 200,
                            "caught up under load: applied " + RaftProbe.lastApplied(behind.group()) + " of " + commit
                                    + " (" + healed + " when healed)");
                    allAnswered(sim, sent);
                }));
    }
}
