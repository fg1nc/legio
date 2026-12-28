package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.raft.ChainMachine;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * The Raft log on disk written in batches (group commit): the commands that reach a leader while it
 * syncs share its next sync, and what a client sees stays linearizable through leader crashes and
 * power losses. Over many seeds, with the Raft safety properties checked as in {@link
 * SimulatedRaftTest}.
 */
class SimulatedRaftGroupCommitTest {

    private static final Duration WITHIN = Duration.ofSeconds(60);

    private static final UnaryOperator<Simulation.Builder> ON_DISK = b -> b.nodes(n -> n.cpMemberCount(3)
            .operationTimeout(Duration.ofSeconds(5))
            .persistentMaps("kept")
            .persistenceDir(Path.of(Simulation.MAPS_DIR).toAbsolutePath()));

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

    @Test
    void aBurstOfCommandsSharesTheSyncsOfTheLeader() {
        Seeds.check(ON_DISK, sim -> {
            RaftCluster cluster = fiveNodes(sim);
            SimNode leader = cluster.leader();
            SimDisk disk = sim.disk(leader.host());
            long before = disk.forces();
            List<CompletableFuture<byte[]>> sent = new ArrayList<>();
            for (int i = 0; i < 40; i++) {
                sent.add(cluster.submit(leader, i));
            }
            cluster.await("the submits end", () -> sent.stream().allMatch(CompletableFuture::isDone), WITHIN);
            sent.forEach(CompletableFuture::join);
            long syncs = disk.forces() - before;
            assertTrue(syncs <= 10, syncs + " syncs of the leader's disk for 40 commands sent at once");
            cluster.awaitConverged(WITHIN);
            assertEquals(40, cluster.values(cluster.others().get(0)).size());
        });
    }

    /** One operation as a client saw it: when it started and ended, in virtual nanoseconds. */
    private static final class Op {
        final boolean submit;
        final long value;
        final long invoked;
        final SimNode from;
        volatile long returned = Long.MAX_VALUE;
        volatile boolean ok;
        volatile List<Long> read;

        Op(boolean submit, long value, long invoked, SimNode from) {
            this.submit = submit;
            this.value = value;
            this.invoked = invoked;
            this.from = from;
        }
    }

    @Test
    void historiesStayLinearizableThroughLeaderCrashesAndPowerLosses() {
        Seeds.check(ON_DISK, sim -> {
            RaftCluster cluster = fiveNodes(sim);
            Random random = new Random(sim.seed());
            List<Op> history = new ArrayList<>();
            long next = 1;
            for (int round = 0; round < 6; round++) {
                for (int i = 0; i < 25; i++) {
                    List<SimNode> alive = cluster.alive();
                    SimNode from = alive.get(random.nextInt(alive.size()));
                    long now = sim.scheduler().elapsed().toNanos();
                    Op op = random.nextInt(4) == 0 ? new Op(false, 0, now, from) : new Op(true, next++, now, from);
                    history.add(op);
                    CompletableFuture<byte[]> sent = op.submit
                            ? cluster.group(from).submit(ChainMachine.command(op.value))
                            : cluster.group(from).query(new byte[0]);
                    sent.whenComplete((answer, error) -> {
                        op.returned = sim.scheduler().elapsed().toNanos();
                        op.ok = error == null;
                        if (error == null && !op.submit) {
                            op.read = ChainMachine.values(answer);
                        }
                    });
                    if (random.nextBoolean()) {
                        cluster.run(Duration.ofMillis(random.nextInt(20)));
                    }
                }
                if (round == 2 || round == 4) {
                    SimNode victim = cluster.leader();
                    if (victim != null) {
                        cluster.crash(victim);
                        if (round == 4) {
                            sim.powerLoss(victim.host());
                        }
                        cluster.run(Duration.ofSeconds(2));
                        cluster.start(victim.host());
                    }
                }
            }
            // an operation of a node that crashed never ends: its outcome stays unknown
            cluster.await(
                    "every operation of a live node ends",
                    () -> history.stream()
                            .filter(op -> cluster.alive().contains(op.from))
                            .allMatch(op -> op.returned != Long.MAX_VALUE),
                    WITHIN);
            cluster.awaitConverged(WITHIN);
            List<Long> log = cluster.values(cluster.others().get(0));
            check(history, log);
        });
    }

    /**
     * The history is linearizable for a log of values: each acknowledged value is in the final log,
     * in the order of real time, and each read is a prefix of it that holds every value acknowledged
     * before the read began, and no fewer values than a read that ended before it began.
     */
    private static void check(List<Op> history, List<Long> log) {
        Map<Long, Integer> position = new HashMap<>();
        for (int i = 0; i < log.size(); i++) {
            position.putIfAbsent(log.get(i), i);
        }
        List<Op> acknowledged =
                history.stream().filter(op -> op.submit && op.ok).toList();
        for (Op op : acknowledged) {
            assertTrue(position.containsKey(op.value), "acknowledged value " + op.value + " lost");
        }
        for (Op a : acknowledged) {
            for (Op b : acknowledged) {
                if (a.returned < b.invoked) {
                    assertTrue(
                            position.get(a.value) < position.get(b.value),
                            a.value + " acknowledged before " + b.value + " was sent, yet after it in the log");
                }
            }
        }
        List<Op> reads = history.stream().filter(op -> !op.submit && op.ok).toList();
        for (Op read : reads) {
            assertEquals(log.subList(0, read.read.size()), read.read, "a read is a prefix of the log");
            for (Op a : acknowledged) {
                if (a.returned < read.invoked) {
                    assertTrue(
                            position.get(a.value) < read.read.size(),
                            "a read misses " + a.value + ", acknowledged before it began");
                }
            }
            for (Op earlier : reads) {
                if (earlier.returned < read.invoked) {
                    assertTrue(
                            read.read.size() >= earlier.read.size(),
                            "a read sees fewer values than one that ended before it began");
                }
            }
        }
    }
}
