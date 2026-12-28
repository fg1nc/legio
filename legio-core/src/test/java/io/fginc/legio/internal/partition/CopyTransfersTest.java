package io.fginc.legio.internal.partition;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.internal.net.Ack;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.partition.PartitionMessages.Copy;
import io.fginc.legio.internal.partition.PartitionMessages.Digest;
import io.fginc.legio.internal.partition.PartitionMessages.HandOff;
import io.fginc.legio.internal.partition.PartitionMessages.Leaves;
import io.fginc.legio.internal.partition.PartitionMessages.Pull;
import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.sim.Simulation;
import io.fginc.legio.spi.TransportFactory;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class CopyTransfersTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    @Test
    void aLateAckCannotTakeBackOrReleaseTheNextTransfersTurn() throws IOException {
        var delay = Duration.ofMillis(100);
        try (Simulation sim = Simulation.builder(557).latency(delay, delay).build()) {
            var sender = messenger(sim, "sender");
            var gone = new Member("gone", "gone", 5701, false);
            var live = new Member("live", "live", 5701, false);
            messenger(sim, gone.host());
            messenger(sim, live.host());
            var present = new HashSet<>(Set.of(gone.uuid(), live.uuid()));
            var transfers = new CopyTransfers(
                    sender,
                    sim.scheduler().group("copies"),
                    TIMEOUT,
                    1,
                    new AtomicLong()::incrementAndGet,
                    present::contains);
            var copy = new CopyTransfers.Outgoing(1, Transfers.Snapshot.of(List.of(), Map.of(), List.of()));
            var first = transfers.restore(gone, 0, copy, TIMEOUT);
            var second = transfers.restore(live, 1, copy, TIMEOUT);
            assertArrayEquals(new int[] {1, 1}, transfers.load());

            sim.runFor(Duration.ofMillis(150)); // The first acknowledgement is on the wire.
            present.remove(gone.uuid());
            transfers.cancelDeparted();
            sim.runFor(Duration.ofMillis(10));
            assertTrue(first.isDone());
            assertFalse(first.join());
            assertArrayEquals(new int[] {1, 0}, transfers.load());

            present.add(gone.uuid());
            sim.runFor(Duration.ofMillis(100)); // The late acknowledgement arrives.
            assertFalse(second.isDone());
            assertArrayEquals(new int[] {1, 0}, transfers.load());
            sim.runFor(Duration.ofMillis(150));
            assertTrue(second.isDone());
            assertTrue(second.join());
            assertArrayEquals(new int[] {0, 0}, transfers.load());
        }
    }

    @Test
    void aRestoreThatExpiresInTheQueueNeverSendsOrTakesAnotherTransfersTurn() throws IOException {
        var delay = Duration.ofMillis(100);
        try (Simulation sim = Simulation.builder(741).latency(delay, delay).build()) {
            var sender = messenger(sim, "sender");
            var live = new Member("live", "live", 5701, false);
            messenger(sim, live.host());
            AtomicLong started = new AtomicLong();
            var transfers = new CopyTransfers(
                    sender, sim.scheduler().group("copies"), TIMEOUT, 1, started::incrementAndGet, live.uuid()::equals);
            var copy = new CopyTransfers.Outgoing(1, Transfers.Snapshot.of(List.of(), Map.of(), List.of()));
            var first = transfers.restore(live, 0, copy, TIMEOUT);
            var expired = transfers.restore(live, 1, copy, Duration.ofMillis(50));
            var last = transfers.restore(live, 2, copy, TIMEOUT);
            sim.runFor(Duration.ofMillis(100));
            assertTrue(expired.isDone());
            assertFalse(expired.join());
            assertFalse(first.isDone());
            assertArrayEquals(new int[] {1, 2}, transfers.load());
            sim.runFor(Duration.ofMillis(350));
            assertTrue(first.isDone());
            assertTrue(last.isDone());
            assertTrue(first.join());
            assertTrue(last.join());
            assertEquals(2, started.get());
            assertArrayEquals(new int[] {0, 0}, transfers.load());
        }
    }

    /** A pull that times out keeps its turn between attempts; once unwanted, it gives it up at once. */
    @Test
    void anUnwantedPullGivesItsTurnToAWaitingPush() throws IOException {
        var delay = Duration.ofMillis(1);
        try (Simulation sim = Simulation.builder(816).latency(delay, delay).build()) {
            var sender = messenger(sim, "sender");
            var live = new Member("live", "live", 5701, false);
            messenger(sim, live.host());
            sim.network().dropRequests((from, bytes) -> ByteBuffer.wrap(bytes).getShort() == Pull.TYPE.id());
            var transfers = new CopyTransfers(
                    sender,
                    sim.scheduler().group("copies"),
                    TIMEOUT,
                    1,
                    new AtomicLong()::incrementAndGet,
                    live.uuid()::equals);
            var wanted = new AtomicBoolean(true);
            var pull = transfers.pull(live, 0, new byte[0], new CopyTransfers.Target() {
                @Override
                public boolean wanted() {
                    return wanted.get();
                }

                @Override
                public long epoch() {
                    return 0;
                }

                @Override
                public void merge(Copy chunk) {}
            });
            var copy = new CopyTransfers.Outgoing(1, Transfers.Snapshot.of(List.of(), Map.of(), List.of()));
            var push = transfers.push(live, 1, () -> copy);
            sim.runFor(TIMEOUT.multipliedBy(5));
            transfers.cancelUnwanted();
            sim.runFor(Duration.ofMillis(10));
            assertFalse(pull.isDone(), "a wanted pull goes on");
            assertArrayEquals(new int[] {1, 1}, transfers.load());

            wanted.set(false);
            transfers.cancelUnwanted();
            sim.runFor(Duration.ofMillis(10));
            assertTrue(pull.isDone());
            assertFalse(pull.join());
            assertTrue(push.isDone());
            assertTrue(push.join());
            assertArrayEquals(new int[] {0, 0}, transfers.load());
        }
    }

    private static Messenger messenger(Simulation sim, String host) throws IOException {
        var group = sim.scheduler().group(host);
        var transport = sim.network().transports(group).open(new TransportFactory.Settings(host, 5701, false, TIMEOUT));
        var messenger = new Messenger(
                transport, group, TIMEOUT, new HybridClock(sim.scheduler().clock(), TIMEOUT));
        messenger.register(HandOff.TYPE, _ -> new Ack());
        messenger.register(Leaves.TYPE);
        messenger.register(Pull.TYPE);
        messenger.register(Digest.TYPE, _ -> new Leaves(Transfers.leaves(List.of())));
        messenger.start();
        return messenger;
    }
}
