package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.LocalEvents;
import io.fginc.legio.TestPorts;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** An idle topic stream reads the topic's primary less and less often, and at once after a message. */
class TopicStreamIdleTest {

    @Test
    void anIdleStreamBacksOffAndAMessageResetsIt() throws Exception {
        LegioNode legio = LegioNode.start(LegioConfig.builder()
                .clusterName("topic-idle-" + System.nanoTime())
                .bindAddress("127.0.0.1")
                .port(TestPorts.one())
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .build());
        try {
            var topic = legio.<String>memberTopic("idle", 16);
            List<Long> pauses = new ArrayList<>();
            try (LocalEvents stream = LocalEvents.subscribe(topic, 0, pauses::add)) {
                for (int i = 0; i < 30; i++) assertNull(stream.poll());
                long waited = pauses.stream().mapToLong(Long::longValue).sum();
                double readsPerSecond = 30 * 1000.0 / waited;
                assertTrue(readsPerSecond < 1, "reads per second while idle: " + readsPerSecond);
                assertEquals(LocalEvents.IDLE_MAX_MS, pauses.getLast());

                topic.publish("hello");
                assertNotNull(stream.poll());
                pauses.clear();
                assertNull(stream.poll());
                assertEquals(List.of(LocalEvents.IDLE_MIN_MS), pauses, "after a message, the next read comes soon");
            }

            // An empty topic keeps the cursor: only a message shows that the sequences started again.
            var other = legio.<String>memberTopic("other", 16);
            try (LocalEvents stream = LocalEvents.subscribe(other, 5, pauses::add)) {
                assertNull(stream.poll());
                assertNull(stream.poll());
                other.publish("new");
                var gap = stream.poll();
                assertEquals(0, gap.cursor());
                assertEquals(-1, gap.count());
                assertEquals("new", stream.poll().value());
            }
        } finally {
            legio.shutdown();
        }
    }
}
