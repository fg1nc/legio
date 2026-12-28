package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.data.DataMessages.MapRequest;
import io.fginc.legio.internal.data.DataMessages.MapResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class CollectionsSimulationTest {
    private static Simulation.Builder remote(Simulation.Builder b) {
        return b.nodes(n -> n.partitionCount(7).callTimeout(Duration.ofMillis(200)))
                .node("node-3", n -> n.liteMember(true));
    }

    @Test
    void losingTheAnswerAfterPollDoesNotConsumeTheNextItem() {
        Seeds.check(CollectionsSimulationTest::remote, sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            SimulatedClusterTest.awaitRedundancy(sim, a, io.fginc.legio.Redundancy.SAFE);
            var queue = client.memberApi().<String>memberQueue("jobs", 2);
            assertTrue(queue.offer("first"));
            assertTrue(queue.offer("second"));
            assertFalse(queue.offer("full"));
            var lost = new AtomicBoolean();
            sim.network()
                    .dropAnswers(bytes -> ByteBuffer.wrap(bytes).getShort() == MapResponse.TYPE.id()
                            && lost.compareAndSet(false, true));
            assertThrows(UnknownOutcomeException.class, queue::poll);
            assertTrue(lost.get());
            assertEquals("second", queue.poll());
            assertNull(queue.poll());
        });
    }

    @Test
    void aRemotePollAndASliceExchangeOnlyTheRequestedElements() {
        AtomicLong requests = new AtomicLong();
        AtomicLong answers = new AtomicLong();
        Seeds.runOne(17, CollectionsSimulationTest::remote, sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            SimulatedClusterTest.awaitRedundancy(sim, a, io.fginc.legio.Redundancy.SAFE);
            var queue = client.memberApi().<String>memberQueue("jobs", 64);
            var topic = client.<String>topic("updates", 64);
            String payload = "x".repeat(1024);
            var data = java.util.Collections.nCopies(64, payload);
            queue.addAll(data);
            topic.publishAll(data);
            sim.network().observeRequests(bytes -> {
                if (ByteBuffer.wrap(bytes).getShort() == MapRequest.TYPE.id()) requests.addAndGet(bytes.length);
            });
            sim.network().observeAnswers(bytes -> {
                if (ByteBuffer.wrap(bytes).getShort() == MapResponse.TYPE.id()) answers.addAndGet(bytes.length);
            });
            assertEquals(payload, queue.poll());
            assertEquals(List.of(payload, payload), topic.read(62, 2).messages());
        });
        String measured = "client requests " + requests.get() + " bytes, replies " + answers.get() + " bytes";
        System.getLogger(CollectionsSimulationTest.class.getName()).log(System.Logger.Level.INFO, measured);
        assertTrue(requests.get() > 0 && requests.get() < 1024, measured);
        assertTrue(answers.get() >= 3 * 1024 && answers.get() < 4 * 1024, measured);
    }

    @Test
    void plainMapsAndQueuesDoNotTriggerReplicaTraffic() {
        Seeds.runOne(23, b -> b.nodes(n -> n.syncInterval(Duration.ofMillis(200))), sim -> {
            var a = sim.start();
            var b = sim.start();
            sim.awaitMembers(2, a, b);
            var summaries = new AtomicLong();
            sim.network().observeRequests(bytes -> {
                if (ByteBuffer.wrap(bytes).getShort() == 179) summaries.addAndGet(bytes.length);
            });
            a.map("orders").put("k", "v");
            a.memberApi().memberQueue("items", 2).offer("x");
            a.topic("feed", 2).publish("y");
            sim.runFor(Duration.ofSeconds(2));
            assertEquals(0, summaries.get());
            a.counter("n").incrementAndGet();
            sim.runFor(Duration.ofSeconds(2));
            assertTrue(summaries.get() > 0);
            assertEquals(1, b.counter("n").get());
        });
    }
}
