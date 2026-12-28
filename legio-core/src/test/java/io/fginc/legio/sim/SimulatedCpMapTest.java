package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.CpMap;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.cp.CpMaps;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * CP map transactions on real Raft groups: 3 CP members and 2 other members, over many seeds.
 * Clients on several members move money between accounts with multi-key transactions while the
 * leader of the group crashes, while the cluster is cut in two, or while messages get lost: the total
 * stays exact, and a counter that every transfer increments in the same transaction shows that no
 * acknowledged transfer was lost nor applied twice.
 */
class SimulatedCpMapTest {

    private static final Duration WITHIN = Duration.ofSeconds(60);
    private static final int ACCOUNTS = 5;
    private static final long BALANCE = 100;
    private static final String COUNT = "transfers";

    private static final UnaryOperator<Simulation.Builder> CP =
            b -> b.nodes(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(5)));

    /** What a client did: transfers acknowledged, and those whose outcome it could not know. */
    private record Tally(int committed, int unknown) {}

    private static RaftGroup group(SimNode node) {
        return node.raftGroups().group(CpMaps.GROUP, CpMaps::stateMachine);
    }

    private static List<SimNode> fiveNodes(Simulation sim) {
        List<SimNode> nodes = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            nodes.add(sim.start());
        }
        sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
        sim.await("a leader of the maps", () -> leader(nodes) != null, WITHIN);
        return nodes;
    }

    private static SimNode leader(List<SimNode> nodes) {
        SimNode best = null;
        for (SimNode n : nodes) {
            RaftGroup g = group(n);
            if (RaftProbe.leading(g) && (best == null || RaftProbe.term(g) > RaftProbe.term(group(best)))) {
                best = n;
            }
        }
        return best;
    }

    private static void openAccounts(SimNode node) {
        CpMap<String, Long> accounts = node.cp().map("accounts");
        accounts.transact(tx -> {
            for (int i = 0; i < ACCOUNTS; i++) {
                tx.put("acc" + i, BALANCE);
            }
            tx.put(COUNT, 0L);
        });
    }

    /** Starts a client on {@code node} that runs {@code transfers} random transfers. */
    private static CompletableFuture<Tally> client(SimNode node, long seed, int transfers) {
        CompletableFuture<Tally> tally = new CompletableFuture<>();
        node.run("transfers", () -> {
            Random random = new Random(seed);
            CpMap<String, Long> accounts = node.cp().map("accounts");
            int committed = 0;
            int unknown = 0;
            for (int i = 0; i < transfers; i++) {
                String from = "acc" + random.nextInt(ACCOUNTS);
                String to = "acc" + random.nextInt(ACCOUNTS);
                long amount = 1 + random.nextInt(20);
                try {
                    accounts.transact(tx -> {
                        long a = tx.get(from);
                        if (a < amount) {
                            tx.put(COUNT, tx.get(COUNT) + 1);
                            return;
                        }
                        tx.put(from, a - amount);
                        tx.put(to, tx.get(to) + amount);
                        tx.put(COUNT, tx.get(COUNT) + 1);
                    });
                    committed++;
                } catch (LegioException e) {
                    unknown++;
                }
            }
            tally.complete(new Tally(committed, unknown));
        });
        return tally;
    }

    /** Checks the total and the counter, read from {@code reader}; returns the counter. */
    private static long check(SimNode reader, List<CompletableFuture<Tally>> clients) {
        CpMap<String, Long> accounts = reader.cp().map("accounts");
        long[] balances = new long[ACCOUNTS];
        long count = accounts.transactAndGet(tx -> {
            for (int i = 0; i < ACCOUNTS; i++) {
                balances[i] = tx.get("acc" + i);
            }
            return tx.get(COUNT);
        });
        assertEquals(ACCOUNTS * BALANCE, Arrays.stream(balances).sum(), "total of " + Arrays.toString(balances));
        int committed = 0;
        int unknown = 0;
        for (CompletableFuture<Tally> c : clients) {
            committed += c.join().committed();
            unknown += c.join().unknown();
        }
        assertTrue(
                count >= committed && count <= committed + unknown,
                "every acknowledged transfer applied once: counter " + count + ", acknowledged " + committed
                        + ", unknown " + unknown);
        for (int i = 0; i < ACCOUNTS; i++) {
            assertTrue(balances[i] >= 0, "no overdraft: " + Arrays.toString(balances));
        }
        return count;
    }

    /** Waits until the live CP members applied the same commands and hold the same maps. */
    private static void awaitConverged(Simulation sim, List<SimNode> alive) {
        sim.await(
                "the CP members converge",
                () -> {
                    SimNode leader = leader(alive);
                    if (leader == null) {
                        return false;
                    }
                    RaftGroup lg = group(leader);
                    List<String> peers = RaftProbe.peers(lg);
                    for (SimNode n : alive) {
                        RaftGroup g = group(n);
                        if (peers.contains(RaftProbe.selfId(g))
                                && (RaftProbe.lastApplied(g) != RaftProbe.commitIndex(lg)
                                        || !Arrays.equals(RaftProbe.state(g), RaftProbe.state(lg)))) {
                            return false;
                        }
                    }
                    return true;
                },
                WITHIN);
    }

    @Test
    void transfersKeepTheTotalThroughALeaderCrash() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            List<SimNode> clients = nodes.stream().filter(n -> n != leader).toList();
            openAccounts(clients.getFirst());
            List<CompletableFuture<Tally>> tallies = new ArrayList<>();
            for (int i = 0; i < clients.size(); i++) {
                tallies.add(client(clients.get(i), sim.seed() * 100 + i, 12));
            }
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 300)));
            assertTrue(tallies.stream().anyMatch(t -> !t.isDone()), "the crash comes while clients transfer");
            leader.crash();
            sim.await("the clients end", () -> tallies.stream().allMatch(CompletableFuture::isDone), WITHIN);
            long count = check(clients.getFirst(), tallies);
            assertTrue(count > 0, "some transfers went through");
            awaitConverged(sim, clients);
            for (SimNode n : clients) {
                assertEquals(count, (long) n.cp().<String, Long>map("accounts").get(COUNT), n + " reads the same");
            }
        });
    }

    @Test
    void transfersKeepTheTotalThroughAPartition() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            openAccounts(nodes.getFirst());
            // The leader and one other member on the small side: it cannot commit there.
            SimNode buddy = nodes.stream().filter(n -> n != leader).findFirst().orElseThrow();
            List<SimNode> small = List.of(leader, buddy);
            List<SimNode> large = nodes.stream().filter(n -> !small.contains(n)).toList();
            List<CompletableFuture<Tally>> tallies = new ArrayList<>();
            for (int i = 0; i < nodes.size(); i++) {
                tallies.add(client(nodes.get(i), sim.seed() * 100 + i, 10));
            }
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 300)));
            assertTrue(tallies.stream().anyMatch(t -> !t.isDone()), "the cut comes while clients transfer");
            sim.partition(small, large);
            sim.runFor(Duration.ofSeconds(8));
            sim.heal();
            sim.await("the clients end", () -> tallies.stream().allMatch(CompletableFuture::isDone), WITHIN);
            check(nodes.get(4), tallies);
            awaitConverged(sim, nodes);
        });
    }

    @Test
    void transfersKeepTheTotalWhenMessagesAreLost() {
        Seeds.check(CP.andThen(b -> b.lossRate(0.02))::apply, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            openAccounts(nodes.getFirst());
            List<CompletableFuture<Tally>> tallies = new ArrayList<>();
            for (int i = 0; i < nodes.size(); i++) {
                tallies.add(client(nodes.get(i), sim.seed() * 100 + i, 10));
            }
            sim.await("the clients end", () -> tallies.stream().allMatch(CompletableFuture::isDone), WITHIN);
            check(nodes.getFirst(), tallies);
        });
    }
}
