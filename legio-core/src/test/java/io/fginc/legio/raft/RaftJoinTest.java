package io.fginc.legio.raft;

import static io.fginc.legio.raft.RaftLogTest.A;
import static io.fginc.legio.raft.RaftLogTest.B;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.raft.RaftMessages.AppendRequest;
import io.fginc.legio.sim.Simulation;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A member that learns from the leaders that the CP groups are formed, one message per group. */
class RaftJoinTest {
    private final Simulation sim = Simulation.builder(1).build();
    private final RaftStore store = RaftStore.memory(A.id());
    private final RaftService service = new RaftService(
            3,
            RaftSettings.of(100, Duration.ofSeconds(5)),
            A.member(),
            null,
            null,
            sim.scheduler().group("follower"),
            sim.scheduler().clock(),
            new Random(1),
            store);
    private final RaftNode first = (RaftNode) service.group("first", RegistryMachine::new);
    private final RaftNode second = (RaftNode) service.group("second", RegistryMachine::new);

    /** Holding the lock of the first group while waiting for the second would block both when each hears its leader. */
    @Test
    @Timeout(60)
    void aGroupThatJoinsNeverWaitsForAnotherOneUnderItsOwnLock() throws Exception {
        CompletableFuture<Boolean> joined;
        synchronized (second) {
            joined = CompletableFuture.supplyAsync(() -> heartbeat(first));
            while (store.boot() == null) {
                Thread.sleep(1);
            }
            long term = CompletableFuture.supplyAsync(first::term).get(10, TimeUnit.SECONDS);
            assertEquals(1, term);
            assertFalse(joined.isDone(), "the second group joins before the answer");
        }
        assertTrue(joined.get(10, TimeUnit.SECONDS));
        assertTrue(heartbeat(second));
        assertEquals("boot", store.boot().id());
    }

    private static boolean heartbeat(RaftNode node) {
        return node.onAppend(new AppendRequest(node.name(), "boot", A.id(), B, 1, 0, 0, List.of(), 0, 0))
                .success();
    }
}
