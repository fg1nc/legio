package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.CpMap;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.cp.CpMaps;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * CP map transactions on real Raft groups: 3 CP members and 2 other members, over many seeds.
 * Clients on several members move money between accounts with multi-key transactions while the
 * leader of the group crashes, while the cluster is cut in two, or while messages get lost: the total
 * stays exact, and a counter that every transfer increments in the same transaction shows that no
 * acknowledged transfer was lost nor applied twice. Insertions compete for the same keys: each key has
 * one creator, and no caller mistakes its own insertion for the one of another.
 */
class SimulatedCpMapTest {

    private static final Duration WITHIN = Duration.ofSeconds(60);
    private static final int ACCOUNTS = 5;
    private static final long BALANCE = 100;
    private static final String COUNT = "transfers";

    private static final UnaryOperator<Simulation.Builder> CP =
            b -> b.nodes(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(5)));

    /** An election and its retries fit in one operation. */
    private static final UnaryOperator<Simulation.Builder> PATIENT =
            b -> b.nodes(n -> n.cpMemberCount(3).operationTimeout(Duration.ofSeconds(15)));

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

    /** Runs {@code call} on {@code node}; a future of what it gives or throws. */
    private static <T> CompletableFuture<T> start(SimNode node, Function<CpMap<String, String>, T> call) {
        CompletableFuture<T> result = new CompletableFuture<>();
        node.run("caller", () -> {
            try {
                result.complete(call.apply(node.cp().map("keys")));
            } catch (RuntimeException e) {
                result.completeExceptionally(e);
            }
        });
        return result;
    }

    private static boolean copy(SimNode node, SimNode leader) {
        return RaftProbe.peers(group(leader)).contains(RaftProbe.selfId(group(node)));
    }

    /** Starts {@code write} on a member without a copy, and returns once the leader applied it, unanswered. */
    private static <T> CompletableFuture<T> appliedWithoutAnswer(
            Simulation sim, SimNode leader, SimNode caller, Function<CpMap<String, String>, T> write) {
        caller.cp().<String, String>map("keys").put("other", "v"); // it knows the leader
        sim.runFor(Duration.ofMillis(100));
        long before = RaftProbe.lastApplied(group(leader));
        CompletableFuture<T> answer = start(caller, write);
        sim.await("the leader applies the write", () -> RaftProbe.lastApplied(group(leader)) > before, WITHIN);
        assertFalse(answer.isDone(), "the caller already has its answer");
        return answer;
    }

    @Test
    void anInsertionAppliedByALeaderThatDiesBeforeAnsweringIsStillTheOneOfItsCaller() {
        Seeds.check(CP, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            SimNode caller =
                    nodes.stream().filter(n -> !copy(n, leader)).findFirst().orElseThrow();
            CompletableFuture<List<String>> answer = appliedWithoutAnswer(sim, leader, caller, keys -> {
                List<String> found = new ArrayList<>();
                found.add(keys.putIfAbsent("k", "mine"));
                found.add(keys.putIfAbsent("k", "again"));
                return found;
            });
            leader.crash();
            assertEquals(Arrays.asList(null, "mine"), sim.result(answer, WITHIN));
            assertEquals("mine", caller.cp().<String, String>map("keys").get("k"));
        });
    }

    /** Half of the clients insert with a transaction, half with {@code putIfAbsent}. */
    @Test
    void eachKeyHasOneCreatorWhileTheLeaderDies() {
        Seeds.check(PATIENT, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            List<SimNode> alive = nodes.stream().filter(n -> n != leader).toList();
            int count = 12;
            List<CompletableFuture<List<String>>> clients = new ArrayList<>();
            for (int c = 0; c < alive.size() * 2; c++) {
                String me = "client-" + c;
                boolean transaction = c % 2 == 0;
                clients.add(start(alive.get(c / 2), keys -> {
                    List<String> found = new ArrayList<>();
                    for (int i = 0; i < count; i++) {
                        String key = "k" + i;
                        String present = transaction
                                ? keys.transactAndGet(tx -> {
                                    String value = tx.get(key);
                                    if (value == null) {
                                        tx.put(key, me);
                                    }
                                    return value;
                                })
                                : keys.putIfAbsent(key, me);
                        found.add(present == null ? me : present);
                        if (present == null) {
                            keys.set("created/" + key + "/" + me, "yes");
                            keys.set("waste/" + me, key);
                            keys.delete("waste/" + me);
                        }
                    }
                    return found;
                }));
            }
            sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 60)));
            assertTrue(clients.stream().anyMatch(c -> !c.isDone()), "the crash comes while clients insert");
            leader.crash();
            List<List<String>> found = new ArrayList<>();
            for (CompletableFuture<List<String>> client : clients) {
                found.add(sim.result(client, WITHIN));
            }
            CpMap<String, String> keys = alive.getFirst().cp().map("keys");
            for (int i = 0; i < count; i++) {
                String creator = keys.get("k" + i);
                for (List<String> seen : found) {
                    assertEquals(creator, seen.get(i), "every client agrees on the creator of k" + i);
                }
                assertEquals("yes", keys.get("created/k" + i + "/" + creator));
            }
            assertEquals(2 * count, keys.size(), "one creator per key, and what was deleted is gone");
            awaitConverged(sim, alive);
        });
    }

    /**
     * The caller is cut off after its write applied, and the group forgets the answer meanwhile, to
     * make room for others: a write sent again must not apply again, nor find its own first attempt.
     */
    @Test
    void aWriteWhoseAnswerIsForgottenBeforeItIsSentAgainHasAnUnknownOutcome() {
        List<Function<CpMap<String, String>, Object>> writes = List.of(
                keys -> "found " + keys.putIfAbsent("k", "x"),
                keys -> keys.compareAndSet("k", null, "x"),
                keys -> keys.transactAndGet(tx -> {
                    String value = tx.containsKey("k") ? tx.get("k") + "x" : "x";
                    tx.put("k", value);
                    return value;
                }));
        writes.forEach(write -> Seeds.check(PATIENT, sim -> {
            List<SimNode> nodes = fiveNodes(sim);
            SimNode leader = leader(nodes);
            SimNode caller =
                    nodes.stream().filter(n -> !copy(n, leader)).findFirst().orElseThrow();
            CompletableFuture<Object> answer = appliedWithoutAnswer(sim, leader, caller, write);
            sim.network().isolate(caller.host());
            CpMap<String, String> others = leader.cp().map("others");
            String large = "v".repeat(256 * 1024);
            for (int i = 0; i < 20; i++) {
                others.put("large", large);
            }
            sim.heal();
            sim.await("the call ends", answer::isDone, WITHIN);
            assertEquals("x", leader.cp().<String, String>map("keys").get("k"));
            assertTrue(answer.isCompletedExceptionally(), () -> "answered " + answer.join());
            assertInstanceOf(UnknownOutcomeException.class, answer.exceptionNow());
            // The other member without a copy asks the wrong ones first: they applied nothing, so it is certain.
            SimNode newcomer = nodes.stream()
                    .filter(n -> !copy(n, leader) && n != caller)
                    .findFirst()
                    .orElseThrow();
            assertNull(newcomer.cp().<String, String>map("keys").putIfAbsent("new", "y"));
        }));
    }
}
