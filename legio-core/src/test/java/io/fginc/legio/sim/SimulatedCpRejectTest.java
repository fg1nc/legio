package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.cp.CpMaps;
import io.fginc.legio.cp.CpStructures;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import io.fginc.legio.spi.StateMachine;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * Commands that are not commands of the CP state machines, sent straight to the groups of the CP
 * structures and of the CP maps on real Raft: the leader refuses them, nothing enters the log, no
 * copy stops, and the next commands apply on every copy.
 */
class SimulatedCpRejectTest {

    private static final Duration WITHIN = Duration.ofSeconds(60);

    private static final UnaryOperator<Simulation.Builder> CP =
            b -> b.nodes(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(5)));

    /** An unknown type, a known type cut short, a whole command followed by one more byte. */
    private static final List<byte[]> MALFORMED = List.of(
            new byte[] {(byte) 0x7F}, new byte[] {1, 0, 0}, new byte[] {2, 0, 0, 0, 0, 0, 0, 0, 1, 9}, new byte[] {});

    private static RaftGroup group(SimNode node, String name, Supplier<StateMachine> machine) {
        return node.raftGroups().group(name, machine);
    }

    @Test
    void malformedCommandsAreRefusedAndBreakNoCopyOfTheStructures() {
        refusedEverywhere(CpStructures.GROUP, CpStructures::stateMachine, node -> {
            long before = node.cp().atomicLong("n").get();
            assertEquals(before + 1, node.cp().atomicLong("n").incrementAndGet());
        });
    }

    @Test
    void malformedCommandsAreRefusedAndBreakNoCopyOfTheMaps() {
        refusedEverywhere(CpMaps.GROUP, CpMaps::stateMachine, node -> {
            node.cp().<String, String>map("m").put("k", "v");
            assertEquals("v", node.cp().<String, String>map("m").get("k"));
        });
    }

    private interface Use {
        void on(SimNode node);
    }

    private static void refusedEverywhere(String name, Supplier<StateMachine> machine, Use use) {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                nodes.add(sim.start());
            }
            sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
            sim.await("a leader", () -> leader(nodes, name, machine) != null, WITHIN);
            SimNode leader = leader(nodes, name, machine);
            List<String> peers = RaftProbe.peers(group(leader, name, machine));
            List<SimNode> copies = nodes.stream()
                    .filter(n -> peers.contains(RaftProbe.selfId(group(n, name, machine))))
                    .toList();
            SimNode outside =
                    nodes.stream().filter(n -> !copies.contains(n)).findFirst().orElseThrow();
            RaftGroup led = group(leader, name, machine);
            sim.await("the leader's first entry committed", () -> RaftProbe.commitIndex(led) > 0, WITHIN);
            long commit = RaftProbe.commitIndex(led);

            // on the leader itself, and forwarded from a member that holds no copy
            for (SimNode from : List.of(leader, outside)) {
                for (byte[] command : MALFORMED) {
                    CompletableFuture<byte[]> sent = group(from, name, machine).submit(command);
                    sim.await("the answer to " + Arrays.toString(command), sent::isDone, WITHIN);
                    CompletionException e = org.junit.jupiter.api.Assertions.assertThrows(
                            CompletionException.class, sent::join, Arrays.toString(command));
                    assertTrue(e.getCause() instanceof LegioException, e.toString());
                    assertTrue(
                            e.getCause().getMessage().contains("refused the command"),
                            e.getCause().getMessage());
                }
            }
            CompletableFuture<byte[]> asked = group(outside, name, machine).query(new byte[] {(byte) 0x7F});
            sim.await("the answer to a malformed query", asked::isDone, WITHIN);
            CompletionException q =
                    org.junit.jupiter.api.Assertions.assertThrows(CompletionException.class, asked::join);
            assertTrue(q.getCause().getMessage().contains("refused the query"), q.toString());
            assertEquals(commit, RaftProbe.commitIndex(group(leader, name, machine)), "nothing entered the log");

            use.on(outside);
            use.on(leader);
            sim.await(
                    "every copy applied the next commands",
                    () -> copies.stream().allMatch(n -> {
                        RaftGroup g = group(n, name, machine);
                        return RaftProbe.lastApplied(g) == RaftProbe.commitIndex(group(leader, name, machine))
                                && RaftProbe.lastApplied(g) > commit;
                    }),
                    WITHIN);
        });
    }

    private static SimNode leader(List<SimNode> nodes, String name, Supplier<StateMachine> machine) {
        SimNode best = null;
        for (SimNode n : nodes) {
            RaftGroup g = group(n, name, machine);
            if (RaftProbe.leading(g)
                    && (best == null || RaftProbe.term(g) > RaftProbe.term(group(best, name, machine)))) {
                best = n;
            }
        }
        return best;
    }
}
