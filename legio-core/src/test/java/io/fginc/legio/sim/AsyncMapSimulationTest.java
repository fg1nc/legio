package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioMap;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.data.DataMessages.Backup;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * The asynchronous operations keep the rules of the synchronous ones when answers are lost and members
 * go, over many seeds ({@link Seeds}): three members, one backup, the caller on one that holds no copy.
 */
class AsyncMapSimulationTest {
    private static final Duration WITHIN = Duration.ofSeconds(60);

    private static final UnaryOperator<Simulation.Builder> SHORT_CALLS =
            b -> b.nodes(n -> n.partitionCount(1).backupCount(1).callTimeout(Duration.ofMillis(100)));

    private record Cluster(Simulation sim, SimNode primary, SimNode backup, SimNode client) {
        static Cluster of(Simulation sim) {
            var nodes = List.of(sim.start(), sim.start(), sim.start());
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            var replicas = nodes.getFirst().node().partitions().table().replicas(0);
            SimNode primary = by(nodes, replicas.get(0).uuid());
            SimNode backup = by(nodes, replicas.get(1).uuid());
            SimNode client = nodes.stream()
                    .filter(n -> n != primary && n != backup)
                    .findFirst()
                    .orElseThrow();
            return new Cluster(sim, primary, backup, client);
        }

        private static SimNode by(List<SimNode> nodes, String uuid) {
            return nodes.stream()
                    .filter(n -> n.member().uuid().equals(uuid))
                    .findFirst()
                    .orElseThrow();
        }

        /** Returns once the primary has the request, before the caller gives up waiting for its answer. */
        void withLateAnswer(Runnable send) {
            sim.network().latency(Duration.ofMillis(60), Duration.ofMillis(60));
            send.run();
            sim.runFor(Duration.ofMillis(70));
            sim.network().latency(Duration.ofMillis(1), Duration.ofMillis(1));
        }

        Throwable failure(CompletableFuture<?> operation) {
            sim.await("the operation ends", operation::isDone, WITHIN);
            assertTrue(operation.isCompletedExceptionally(), "it should fail");
            return operation.exceptionNow();
        }
    }

    /** Sent again, a put or a remove would answer the value it left itself: never sent twice. */
    @Test
    void aLostAnswerIsAnUnknownOutcomeForAPutAndARemove() {
        Seeds.check(SHORT_CALLS, sim -> {
            var c = Cluster.of(sim);
            LegioMap<String, String> map = c.client().map("m");
            map.put("removed", "1");
            map.put("deleted", "1");
            var operations = new ArrayList<CompletableFuture<?>>();
            c.withLateAnswer(() -> {
                operations.add(map.putAsync("put", "1"));
                operations.add(map.removeAsync("removed"));
                operations.add(map.deleteAsync("deleted"));
            });
            for (var operation : operations) assertInstanceOf(UnknownOutcomeException.class, c.failure(operation));
            assertEquals("1", map.get("put"));
            assertNull(map.get("removed"));
            assertNull(map.get("deleted"));
        });
    }

    /** A set is sent again with the date of the lost attempt, and leaves a later write alone. */
    @Test
    void aSetAndABatchSentAgainLeaveALaterWriteAlone() {
        Seeds.check(SHORT_CALLS, sim -> {
            var c = Cluster.of(sim);
            LegioMap<String, String> map = c.client().map("m");
            LegioMap<String, String> local = c.primary().map("m");
            var operations = new ArrayList<CompletableFuture<?>>();
            c.withLateAnswer(() -> {
                operations.add(map.setAsync("k", "A"));
                operations.add(map.putAllAsync(Map.of("batch", "A")));
            });
            assertEquals("A", local.get("k"));
            assertEquals("A", local.get("batch"));
            local.set("k", "B");
            local.set("batch", "B");
            for (var operation : operations) sim.result(operation, WITHIN);
            assertEquals("B", map.get("k"));
            assertEquals("B", map.get("batch"));
        });
    }

    @Test
    void operationsWaitForTheNewPrimaryWhenThePrimaryCrashedBeforeTheCall() {
        Seeds.check(SHORT_CALLS, sim -> {
            var c = Cluster.of(sim);
            LegioMap<String, String> map = c.client().map("m");
            map.put("k", "1");
            c.primary().crash();
            var read = map.getAsync("k");
            var set = map.setAsync("set", "1");
            var put = map.putAsync("put", "1");
            var batch = map.putAllAsync(Map.of("a", "1", "b", "1"));
            assertEquals("1", sim.result(read, WITHIN));
            for (var write : List.of(set, put, batch)) sim.result(write, WITHIN);
            for (String key : List.of("set", "put", "a", "b")) assertEquals("1", map.get(key));
        });
    }

    /** The common batch writes one key after the other: a lost answer leaves the next ones out. */
    @Test
    void aBatchOfTheCommonContractStopsAtTheAnswerItLost() {
        Seeds.check(SHORT_CALLS, sim -> {
            var c = Cluster.of(sim);
            var map = c.client().memberApi().map("m");
            var entries = new LinkedHashMap<String, String>();
            for (int i = 0; i < 10; i++) entries.put("k" + i, "v");
            var copies = new int[1];
            var cut = new AtomicBoolean();
            sim.network().observeRequests(bytes -> {
                if (ByteBuffer.wrap(bytes).getShort() == Backup.TYPE.id() && ++copies[0] == 5) cut.set(true);
            });
            sim.network().dropAnswers(bytes -> cut.get());
            var batch = map.putAllAsync(entries);
            sim.await("the answers are lost", cut::get, WITHIN);
            sim.runFor(Duration.ofMillis(200));
            Throwable failure = c.failure(batch);
            sim.network().dropAnswers(bytes -> false);
            assertInstanceOf(LegioException.class, failure);
            for (int i = 0; i < 4; i++) assertEquals("v", map.get("k" + i), "k" + i);
            for (int i = 5; i < 10; i++) assertNull(map.get("k" + i), "k" + i);
        });
    }
}
