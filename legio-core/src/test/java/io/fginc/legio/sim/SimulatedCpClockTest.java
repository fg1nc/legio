package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.FencedLock;
import io.fginc.legio.cp.CpStructures;
import io.fginc.legio.raft.RaftGroup;
import io.fginc.legio.raft.RaftProbe;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/**
 * The wall clock of a CP leader set ahead for a moment (by hand, by NTP): the time of the Raft log
 * does not jump with it, so the session of a crashed lock holder still expires one TTL later.
 */
class SimulatedCpClockTest {

    private static RaftGroup group(SimNode node) {
        return node.raftGroups().group(CpStructures.GROUP, CpStructures::stateMachine);
    }

    @Test
    void aLeaderClockSetAheadForOneCommandDoesNotKeepADeadHoldersLock() {
        for (long glitch :
                new long[] {Duration.ofHours(1).toMillis(), -Duration.ofHours(1).toMillis()}) {
            Seeds.seeds(3).forEach(seed -> {
                List<SimWallClock> walls = new ArrayList<>();
                Seeds.runOne(
                        seed,
                        b -> {
                            b.nodes(n -> n.cpMemberCount(3)
                                    .cpSessionTtl(Duration.ofSeconds(2))
                                    .operationTimeout(Duration.ofSeconds(10)));
                            for (int i = 1; i <= 5; i++) {
                                SimWallClock w = new SimWallClock();
                                walls.add(w);
                                b.node("node-" + i, c -> c.clock(w));
                            }
                            return b;
                        },
                        sim -> {
                            walls.forEach(w -> w.base = sim.scheduler().clock());
                            List<SimNode> nodes = new ArrayList<>();
                            for (int i = 0; i < 5; i++) {
                                nodes.add(sim.start());
                            }
                            sim.awaitMembers(5, nodes.toArray(SimNode[]::new));
                            sim.await(
                                    "a leader",
                                    () -> nodes.stream().anyMatch(n -> RaftProbe.leading(group(n))),
                                    Duration.ofSeconds(60));
                            SimNode leader = nodes.stream()
                                    .filter(n -> RaftProbe.leading(group(n)))
                                    .findFirst()
                                    .orElseThrow();
                            List<String> peers = RaftProbe.peers(group(leader));
                            List<SimNode> others = nodes.stream()
                                    .filter(n -> !peers.contains(RaftProbe.selfId(group(n))))
                                    .toList();
                            SimNode holder = others.get(0);
                            SimNode waiter = others.get(1);
                            // the leader's wall clock is off while one command is appended, then set right
                            SimWallClock leaderWall = walls.get(nodes.indexOf(leader));
                            leaderWall.offset = glitch;
                            waiter.cp().atomicLong("n").incrementAndGet();
                            leaderWall.offset = 0;

                            long first = holder.cp().lock("l").lock();
                            holder.crash();
                            long t0 = sim.scheduler().elapsed().toMillis();
                            CompletableFuture<Long> second = new CompletableFuture<>();
                            waiter.run("waiter", () -> {
                                try {
                                    second.complete(waiter.cp().lock("l").tryLock(Duration.ofSeconds(120)));
                                } catch (RuntimeException e) {
                                    second.completeExceptionally(e);
                                }
                            });
                            long token = sim.result(second, Duration.ofSeconds(300));
                            long waited = sim.scheduler().elapsed().toMillis() - t0;
                            assertNotEquals(
                                    FencedLock.INVALID_FENCE, token, "the lock of the dead holder is free again");
                            assertTrue(token > first, "a newer token");
                            assertTrue(waited < 30_000, "freed within a few TTLs, not after " + waited + " ms");
                        });
            });
        }
    }
}
