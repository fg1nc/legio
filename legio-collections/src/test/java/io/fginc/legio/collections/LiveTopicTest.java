package io.fginc.legio.collections;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.TopicListener;
import io.fginc.legio.api.TopicMessage;
import io.fginc.legio.collections.api.LiveTopic;
import io.fginc.legio.collections.api.LiveTopic.Publication;
import io.fginc.legio.spi.ServiceDirectory;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(60)
class LiveTopicTest {
    private final String cluster = UUID.randomUUID().toString();
    private final int[] ports = TestPorts.free(2);

    @TempDir
    Path root;

    private LegioConfig.Builder member(int i) {
        var builder = LegioConfig.builder()
                .clusterName(cluster)
                .multicast(false)
                .port(ports[i])
                .portAutoIncrement(false)
                .dataDir(root.resolve("node-" + i))
                .banner(false);
        if (i > 0) builder.seeds("127.0.0.1:" + ports[0]).liteMember(true);
        return builder;
    }

    private LegioNode live(int i) {
        return LegioNode.start(member(i).service(LiveTopic.SERVICE).build());
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("Did not converge");
            Thread.sleep(10);
        }
    }

    @Test
    void broadcastsToCurrentListenersWithoutReplayEvenAfterRejoiningWithTheSameIdentity() throws Exception {
        try (var a = live(0)) {
            var sender = LiveTopic.<String>on(a, "price");
            var directory = a.serviceDirectory();
            var local = new LinkedBlockingQueue<TopicMessage<String>>();
            var remote = new LinkedBlockingQueue<TopicMessage<String>>();
            ServiceDirectory.Target previous;
            try (var b = live(1)) {
                await(() -> directory.targets(LiveTopic.SERVICE).size() == 2);
                previous = directory.targets(LiveTopic.SERVICE).stream()
                        .filter(t -> t.uuid().equals(b.localMember().uuid()))
                        .findFirst()
                        .orElseThrow();
                assertEquals(new Publication(2, 2), sender.publish("before"));
                sender.addMessageListener(local::add);
                var receiver = LiveTopic.<String>on(b, "price");
                receiver.addMessageListener(remote::add);
                LiveTopic.<String>on(a, "another").publish("unrelated");
                assertEquals(new Publication(2, 2), sender.publish("first"));
                assertEquals(new TopicMessage<>(0, "first"), local.take());
                assertEquals(new TopicMessage<>(0, "first"), remote.take());
            }
            await(() -> directory.targets(LiveTopic.SERVICE).size() == 1);
            assertEquals(new Publication(1, 1), sender.publish("offline"));
            assertEquals(new TopicMessage<>(1, "offline"), local.take());
            try (var b = live(1)) {
                assertEquals(previous.uuid(), b.localMember().uuid());
                await(() -> directory.targets(LiveTopic.SERVICE).size() == 2);
                assertFalse(directory.targets(LiveTopic.SERVICE).contains(previous));
                LiveTopic.<String>on(b, "price").addMessageListener(remote::add);
                assertEquals(new Publication(2, 2), sender.publish("after"));
                assertEquals(new TopicMessage<>(0, "after"), remote.take());
                assertEquals(new TopicMessage<>(2, "after"), local.take());
            }
        }
    }

    @Test
    void aFullQueueSignalsItsGapWhileTheOtherSubscriberKeepsUp() throws Exception {
        var gate = new CountDownLatch(1);
        var started = new CountDownLatch(1);
        var slow = new LinkedBlockingQueue<String>();
        var fast = new LinkedBlockingQueue<TopicMessage<String>>();
        try (var a = live(0);
                var b = live(1)) {
            await(() -> a.serviceDirectory().targets(LiveTopic.SERVICE).size() == 2);
            var sender = LiveTopic.<String>on(a, "market");
            var receiver = LiveTopic.<String>on(b, "market");
            receiver.addMessageListener(1, new TopicListener<>() {
                @Override
                public void onMessage(TopicMessage<String> message) {
                    started.countDown();
                    try {
                        gate.await();
                    } catch (InterruptedException stopped) {
                        throw new AssertionError(stopped);
                    }
                    slow.add(message.sequence() + "=" + message.value());
                    if (message.sequence() == 0) throw new IllegalStateException("callback failure");
                }

                @Override
                public void onLost(long cursor, long count) {
                    slow.add("gap=" + count + ",next=" + cursor);
                }
            });
            receiver.addMessageListener(fast::add);
            for (int i = 0; i < 4; i++) {
                assertEquals(new Publication(2, 2), sender.publish("v" + i));
                assertEquals(new TopicMessage<>(i, "v" + i), fast.take());
                started.await();
            }
            assertTrue(slow.isEmpty());
            gate.countDown();
            assertEquals("0=v0", slow.take());
            assertEquals("1=v1", slow.take());
            assertEquals("gap=2,next=4", slow.take());
            sender.publish("v4");
            assertEquals("4=v4", slow.take());
        } finally {
            gate.countDown();
        }
    }

    @Test
    void closingDuringACallbackDiscardsItsQueueAndKeepsTheReliableLogSeparate() throws Exception {
        var gate = new CountDownLatch(1);
        var started = new CountDownLatch(1);
        var received = new LinkedBlockingQueue<String>();
        LiveTopic<String> topic;
        try (var node = live(0)) {
            var reliable = node.<String>memberTopic("news", 8);
            reliable.publish("durable");
            topic = LiveTopic.on(node, "news");
            var registration = topic.addMessageListener(message -> {
                started.countDown();
                try {
                    gate.await();
                } catch (InterruptedException stopped) {
                    throw new AssertionError(stopped);
                }
                received.add(message.value());
            });
            topic.publish("active");
            started.await();
            topic.publish("queued");
            registration.close();
            registration.close();
            gate.countDown();
            assertEquals("active", received.take());
            topic.publish("nobody");
            topic.addMessageListener(message -> received.add(message.value()));
            topic.publish("new");
            assertEquals("new", received.take());
            assertEquals(List.of("durable"), reliable.read(0, 8).messages());
            assertNull(received.poll(100, TimeUnit.MILLISECONDS));
        } finally {
            gate.countDown();
        }
        assertThrows(IllegalStateException.class, () -> topic.publish("closed"));
        assertThrows(IllegalStateException.class, () -> topic.addMessageListener(message -> {}));
    }

    @Test
    void unreadableMessagesAdvanceTheLocalPositionAndSignalALoss() throws Exception {
        try (var node = live(0)) {
            var topic = LiveTopic.<String>on(node, "market");
            var received = new LinkedBlockingQueue<String>();
            topic.addMessageListener(new TopicListener<>() {
                @Override
                public void onMessage(TopicMessage<String> message) {
                    received.add(message.sequence() + "=" + message.value());
                }

                @Override
                public void onLost(long cursor, long count) {
                    received.add("gap=" + count + ",next=" + cursor);
                }
            });
            var directory = node.serviceDirectory();
            var target = directory.targets(LiveTopic.SERVICE).getFirst();
            directory.request(target, "publish/market", new byte[0]).get(10, TimeUnit.SECONDS);
            topic.publish("ok");
            assertEquals("gap=1,next=1", received.take());
            assertEquals("1=ok", received.take());
        }
    }

    @Test
    void optInAndValidation() {
        try (var a = LegioNode.start(member(0).build());
                var b = live(1)) {
            assertThrows(IllegalStateException.class, () -> LiveTopic.on(a, "x"));
            assertThrows(IllegalArgumentException.class, () -> LiveTopic.on(b, " "));
            assertThrows(IllegalArgumentException.class, () -> LiveTopic.on(b, "__legio.internal"));
            assertThrows(IllegalArgumentException.class, () -> LiveTopic.on(b, "x".repeat(121)));
            var live = LiveTopic.on(b, "x");
            assertThrows(IllegalArgumentException.class, () -> live.addMessageListener(0, message -> {}));
            assertThrows(IllegalArgumentException.class, () -> live.addMessageListener(10_001, message -> {}));
            assertThrows(NullPointerException.class, () -> live.publish(null));
        }
    }
}
