package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.MemberContext;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.TopicListener;
import io.fginc.legio.api.TopicMessage;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.data.DataMessages.MapResponse;
import io.fginc.legio.spi.ServiceScheduler;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Message listeners and publications without waiting, when members stop and answers are lost. */
class TopicListenerSimulationTest {
    private static final Duration SOON = Duration.ofMinutes(1);

    private static Simulation.Builder lite(Simulation.Builder b) {
        return b.nodes(n -> n.partitionCount(7).callTimeout(Duration.ofMillis(200)))
                .node("node-3", n -> n.liteMember(true));
    }

    /** Keeps the sequences in the order of the calls. A gap of n messages adds a negative entry, -n. */
    private static class Recorder implements TopicListener<Integer> {
        final List<Long> calls = new ArrayList<>();
        long next = -1;
        boolean unknownGap;
        LegioException end;

        @Override
        public void onMessage(TopicMessage<Integer> message) {
            calls.add(message.sequence());
            if (next >= 0) assertEquals(next, message.sequence());
            next = message.cursor();
        }

        @Override
        public void onLost(long cursor, long count) {
            if (count < 0) unknownGap = true;
            else {
                calls.add(-count);
                if (next >= 0) assertEquals(next + count, cursor);
            }
            next = cursor;
        }

        @Override
        public void onEnd(LegioException cause) {
            end = cause;
        }
    }

    private static void pause(ServiceScheduler scheduler, Duration duration) {
        try {
            scheduler.sleep(duration);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private static List<Long> sequences(long from, long to) {
        return java.util.stream.LongStream.range(from, to).boxed().toList();
    }

    private static List<Integer> values(int count) {
        return java.util.stream.IntStream.range(0, count).boxed().toList();
    }

    @Test
    void aCrashDuringACallbackRepeatsThatMessageOnly() {
        Seeds.check(TopicListenerSimulationTest::lite, sim -> {
            var a = sim.start();
            var b = sim.start();
            var reader = sim.start();
            sim.awaitMembers(3, a, b, reader);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            a.<Integer>topic("orders", 64).publishAll(values(20));
            var scheduler = MemberContext.of(reader.memberApi()).scheduler();
            var before = new Recorder() {
                @Override
                public void onMessage(TopicMessage<Integer> message) {
                    super.onMessage(message);
                    pause(scheduler, Duration.ofMillis(100));
                }
            };
            reader.<Integer>topic("orders", 64).addMessageListener("audit", before);
            // Stops during the callback of the seventh.
            sim.await("half of the messages", () -> before.calls.size() == 7, SOON);
            reader.crash();
            sim.awaitMembers(2, a, b);
            assertEquals(sequences(0, 7), before.calls);

            var after = new Recorder();
            var registration = a.<Integer>topic("orders", 64).addMessageListener("audit", after);
            sim.await("the other messages", () -> after.next == 20, SOON);
            assertEquals(sequences(6, 20), after.calls);
            // Polling goes on from the same cursor.
            sim.runFor(Duration.ofSeconds(1));
            registration.close();
            a.<Integer>topic("orders", 64).publish(20);
            assertEquals(20, b.<Integer>topic("orders", 64).subscribe("audit").poll());
        });
    }

    @Test
    void lostAnswersAndAStoppedPrimaryNeitherSkipNorRepeat() {
        Seeds.check(TopicListenerSimulationTest::lite, sim -> {
            var a = sim.start();
            var b = sim.start();
            var reader = sim.start();
            sim.awaitMembers(3, a, b, reader);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var named = new Recorder();
            var local = new Recorder();
            var topic = reader.<Integer>topic("orders", 64);
            topic.addMessageListener("audit", named);
            topic.addMessageListener(0, local);
            a.<Integer>topic("orders", 64).publishAll(values(20));
            var answers = new AtomicInteger();
            sim.network()
                    .dropAnswers(bytes -> ByteBuffer.wrap(bytes).getShort() == MapResponse.TYPE.id()
                            && answers.incrementAndGet() % 5 == 0);
            sim.await("the first messages", () -> named.next == 20 && local.next == 20, SOON);
            assertTrue(answers.get() >= 5);
            sim.network().dropAnswers(bytes -> false);
            a.crash();
            sim.awaitMembers(2, b, reader);
            b.<Integer>topic("orders", 64).publishAll(values(20));
            sim.await("the last messages", () -> named.next == 40 && local.next == 40, SOON);
            assertEquals(sequences(0, 40), named.calls);
            assertEquals(sequences(0, 40), local.calls);
        });
    }

    @Test
    void anUnknownOutcomeReachesItsFutureAndTheOrderIsKept() {
        Seeds.check(TopicListenerSimulationTest::lite, sim -> {
            var a = sim.start();
            var b = sim.start();
            var writer = sim.start();
            sim.awaitMembers(3, a, b, writer);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var topic = writer.<Integer>topic("orders", 64);
            topic.publish(0);
            var lost = new AtomicBoolean();
            sim.network()
                    .dropAnswers(bytes -> ByteBuffer.wrap(bytes).getShort() == MapResponse.TYPE.id()
                            && lost.compareAndSet(false, true));
            var sent = new ArrayList<CompletableFuture<Long>>();
            for (int i = 1; i <= 10; i++) sent.add(topic.publishAsync(i));
            sent.add(topic.publishAllAsync(List.of(11, 12)));
            sim.await("every publication", () -> sent.stream().allMatch(CompletableFuture::isDone), SOON);
            assertInstanceOf(
                    UnknownOutcomeException.class,
                    assertThrows(ExecutionException.class, () -> sent.getFirst().get())
                            .getCause());
            // It was applied: the next ones follow it.
            for (int i = 1; i < 11; i++) assertEquals(i + 1L, sent.get(i).join());
            assertEquals(values(13), topic.read(0, 64).messages());
        });
    }

    @Test
    void aSlowListenerCountsEveryOverwrittenMessage() {
        Seeds.check(TopicListenerSimulationTest::lite, sim -> {
            var a = sim.start();
            var b = sim.start();
            var reader = sim.start();
            sim.awaitMembers(3, a, b, reader);
            var scheduler = MemberContext.of(reader.memberApi()).scheduler();
            var slow = new Recorder() {
                @Override
                public void onMessage(TopicMessage<Integer> message) {
                    super.onMessage(message);
                    pause(scheduler, Duration.ofSeconds(1));
                }
            };
            var quick = new Recorder();
            var topic = reader.<Integer>topic("orders", 40);
            topic.addMessageListener("slow", slow);
            topic.addMessageListener(-1, quick);
            for (int i = 0; i < 200; i++) {
                a.<Integer>topic("orders", 40).publish(i);
                sim.runFor(Duration.ofMillis(50));
            }
            sim.await("both listeners", () -> slow.next == 200 && quick.next == 200, Duration.ofMinutes(5));
            assertEquals(sequences(0, 200), quick.calls);
            long lost =
                    -slow.calls.stream().filter(n -> n < 0).mapToLong(n -> n).sum();
            long received = slow.calls.stream().filter(n -> n >= 0).count();
            assertTrue(lost > 0);
            assertEquals(200, lost + received);

            assertNull(slow.end);
        });
    }

    @Test
    void aNameLearnsWhatWasOverwrittenWhileNobodyListened() {
        Seeds.check(TopicListenerSimulationTest::lite, sim -> {
            var a = sim.start();
            var b = sim.start();
            sim.awaitMembers(2, a, b);
            var topic = a.<Integer>topic("orders", 4);
            topic.publishAll(values(3));
            var first = new Recorder();
            var registration = topic.addMessageListener("audit", first);
            sim.await("three messages", () -> first.next == 3, SOON);
            sim.runFor(Duration.ofSeconds(1));
            registration.close();
            topic.publishAll(values(10));
            var second = new Recorder();
            b.<Integer>topic("orders", 4).addMessageListener("audit", second);
            sim.await("the last messages", () -> second.next == 13, SOON);
            assertEquals(List.of(-6L, 9L, 10L, 11L, 12L), second.calls);
            assertEquals(sequences(0, 3), first.calls);
        });
    }

    @Test
    void aTopicThatStartsAgainIsAnUnknownGap() {
        Seeds.check(b -> b.node("node-2", n -> n.liteMember(true)), sim -> {
            var a = sim.start();
            var reader = sim.start();
            sim.awaitMembers(2, a, reader);
            a.<Integer>topic("orders", 8).publishAll(values(5));
            var named = new Recorder();
            var local = new Recorder();
            reader.<Integer>topic("orders", 8).addMessageListener("audit", named);
            reader.<Integer>topic("orders", 8).addMessageListener(-1, local);
            sim.await("the first messages", () -> named.next == 5 && local.next == 5, SOON);
            // The only data member goes away with the topic and its cursors.
            a.crash();
            var again = sim.start();
            sim.awaitMembers(2, again, reader);
            sim.runFor(Duration.ofSeconds(10));
            again.<Integer>topic("orders", 8).publishAll(values(2));
            sim.await("the new messages", () -> named.next == 2 && local.next == 2, SOON);
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 0L, 1L), named.calls);
            assertEquals(named.calls, local.calls);
            assertTrue(local.unknownGap && named.unknownGap);
            assertNull(local.end);
        });
    }

    @Test
    void aMemberCutOffFromEveryCopyKeepsItsPosition() {
        Seeds.check(b -> b.nodes(n -> n.partitionCount(7).callTimeout(Duration.ofMillis(200))), sim -> {
            var a = sim.start();
            var b = sim.start();
            var reader = sim.start();
            sim.awaitMembers(3, a, b, reader);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            // Several topics: the reader holds a copy of some of them only.
            var listeners = new ArrayList<Recorder>();
            for (int i = 0; i < 6; i++) {
                a.<Integer>topic("orders-" + i, 8).publishAll(values(3));
                var named = new Recorder();
                var local = new Recorder();
                reader.<Integer>topic("orders-" + i, 8).addMessageListener("audit", named);
                reader.<Integer>topic("orders-" + i, 8).addMessageListener(-1, local);
                listeners.addAll(List.of(named, local));
            }
            sim.await("the first messages", () -> listeners.stream().allMatch(r -> r.next == 3), SOON);

            sim.partition(List.of(reader), List.of(a, b));
            sim.awaitMembers(1, reader);
            sim.awaitMembers(2, a, b);
            sim.runFor(Duration.ofSeconds(10));
            sim.heal();
            sim.awaitMembers(3, a, b, reader);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);

            for (int i = 0; i < 6; i++) a.<Integer>topic("orders-" + i, 8).publish(3);
            sim.await("the last message", () -> listeners.stream().allMatch(r -> r.next == 4), SOON);
            for (var listener : listeners) {
                assertEquals(sequences(0, 4), listener.calls);
                assertFalse(listener.unknownGap);
                assertNull(listener.end);
            }
        });
    }
}
