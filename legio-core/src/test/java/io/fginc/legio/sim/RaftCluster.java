package io.fginc.legio.sim;

import io.fginc.legio.raft.ChainMachine;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;

/**
 * A {@link Simulation} whose every node holds the Raft group {@value #GROUP} of a {@link
 * ChainMachine}, with the Raft safety properties checked every {@value #STEP_MILLIS} ms of virtual
 * time while the test waits ({@link RaftProbe}).
 */
final class RaftCluster {

    static final String GROUP = "test-chain";
    static final long STEP_MILLIS = 50;

    private final Simulation sim;
    private final ChainMachine.Oracle oracle = new ChainMachine.Oracle();
    private final RaftProbe probe = new RaftProbe(oracle);
    private final Map<SimNode, RaftGroup> groups = new LinkedHashMap<>();
    /** Every copy ever made, crashed ones included. */
    private final List<RaftGroup> copies = new ArrayList<>();

    private final List<SimNode> down = new ArrayList<>();

    RaftCluster(Simulation sim) {
        this.sim = sim;
    }

    Simulation sim() {
        return sim;
    }

    ChainMachine.Oracle oracle() {
        return oracle;
    }

    /** Starts a node on a new host and registers the group on it, as the node's wiring would. */
    SimNode start() {
        return register(sim.start());
    }

    /** Starts a node on {@code host} again. */
    SimNode start(String host) {
        return register(sim.start(host));
    }

    /** Registers the group on {@code node}, started by the simulation itself; returns it. */
    SimNode register(SimNode node) {
        RaftGroup group = node.raftGroups().group(GROUP, () -> new ChainMachine(oracle));
        groups.put(node, group);
        copies.add(group);
        return node;
    }

    RaftGroup group(SimNode node) {
        return groups.get(node);
    }

    List<SimNode> alive() {
        return groups.keySet().stream().filter(n -> !down.contains(n)).toList();
    }

    void crash(SimNode node) {
        node.crash();
        down.add(node);
    }

    /** Runs for {@code duration}, checking the safety properties at each step. */
    void run(Duration duration) {
        long end = sim.scheduler().elapsed().toMillis() + duration.toMillis();
        while (sim.scheduler().elapsed().toMillis() < end) {
            sim.runFor(Duration.ofMillis(STEP_MILLIS));
            check();
        }
    }

    void check() {
        probe.check(copies);
    }

    /** Runs until {@code condition}, checking at each step; fails after {@code within}. */
    void await(String what, BooleanSupplier condition, Duration within) {
        long end = sim.scheduler().elapsed().toMillis() + within.toMillis();
        while (!condition.getAsBoolean()) {
            if (sim.scheduler().elapsed().toMillis() > end) {
                throw new AssertionError(
                        "Still false after " + within + " of virtual time: " + what + "; " + describe());
            }
            sim.runFor(Duration.ofMillis(STEP_MILLIS));
            check();
        }
    }

    <T> T result(CompletableFuture<T> future, Duration within) {
        await("a result", future::isDone, within);
        return future.join();
    }

    /** The live node that leads the group with the highest term; null when none does. */
    SimNode leader() {
        SimNode best = null;
        for (SimNode n : alive()) {
            RaftGroup g = groups.get(n);
            if (RaftProbe.leading(g) && (best == null || RaftProbe.term(g) > RaftProbe.term(groups.get(best)))) {
                best = n;
            }
        }
        return best;
    }

    SimNode awaitLeader(Duration within) {
        await("a leader", () -> leader() != null, within);
        return leader();
    }

    /** The live nodes that are CP members by the leader's configuration. */
    List<SimNode> cpMembers() {
        SimNode leader = leader();
        if (leader == null) {
            return List.of();
        }
        List<String> peers = RaftProbe.peers(groups.get(leader));
        return alive().stream()
                .filter(n -> peers.contains(RaftProbe.selfId(groups.get(n))))
                .toList();
    }

    /** The live nodes that hold no copy of the group. */
    List<SimNode> others() {
        List<SimNode> cp = cpMembers();
        return alive().stream().filter(n -> !cp.contains(n)).toList();
    }

    CompletableFuture<byte[]> submit(SimNode from, long value) {
        return groups.get(from).submit(ChainMachine.command(value));
    }

    /** The values of the group, read linearizably from {@code from}. */
    List<Long> values(SimNode from) {
        return ChainMachine.values(result(groups.get(from).query(new byte[0]), Duration.ofSeconds(30)));
    }

    /** Waits until every live CP member applied what the leader committed, with equal states. */
    void awaitConverged(Duration within) {
        await(
                "the CP members converge",
                () -> {
                    SimNode leader = leader();
                    if (leader == null) {
                        return false;
                    }
                    long commit = RaftProbe.commitIndex(groups.get(leader));
                    byte[] state = RaftProbe.state(groups.get(leader));
                    for (SimNode n : cpMembers()) {
                        RaftGroup g = groups.get(n);
                        if (RaftProbe.lastApplied(g) != commit || !Arrays.equals(RaftProbe.state(g), state)) {
                            return false;
                        }
                    }
                    return true;
                },
                within);
    }

    String describe() {
        StringBuilder out = new StringBuilder();
        for (Map.Entry<SimNode, RaftGroup> e : groups.entrySet()) {
            RaftGroup g = e.getValue();
            out.append("\n  ")
                    .append(e.getKey())
                    .append(down.contains(e.getKey()) ? " (down)" : "")
                    .append(": ")
                    .append(RaftProbe.role(g))
                    .append(" term ")
                    .append(RaftProbe.term(g))
                    .append(" commit ")
                    .append(RaftProbe.commitIndex(g))
                    .append(" applied ")
                    .append(RaftProbe.lastApplied(g))
                    .append(" snapshot ")
                    .append(RaftProbe.snapshotIndex(g))
                    .append(" peers ")
                    .append(RaftProbe.peers(g).stream()
                            .map(p -> p.substring(0, 8))
                            .toList())
                    .append(" self ")
                    .append(RaftProbe.selfId(g).substring(0, 8));
        }
        return out.toString();
    }
}
