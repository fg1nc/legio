package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.data.DataMessages.Backup;
import io.fginc.legio.internal.data.DataMessages.MapRequest;
import io.fginc.legio.internal.data.DataMessages.MapResponse;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * What a batch on a queue costs, and what it leaves behind when an answer is lost or when the member that holds
 * the queue crashes.
 */
class QueueBatchSimulationTest {
    /** Most elements that one operation takes or adds. */
    private static final int BATCH = 128;

    private static final Duration MINUTE = Duration.ofMinutes(1);

    /** One partition: its owners are those of the queue. The third member holds no data. */
    private static Simulation.Builder one(Simulation.Builder b) {
        return b.nodes(n -> n.partitionCount(1).callTimeout(Duration.ofMillis(200)))
                .node("node-3", n -> n.liteMember(true));
    }

    private static BlockingQueue<Integer> jobs(SimNode node) {
        return node.memberApi().memberQueue("jobs");
    }

    private static List<Integer> range(int from, int to) {
        return IntStream.range(from, to).boxed().toList();
    }

    private static List<Integer> drained(Collection<Integer> queue) {
        List<Integer> left = new ArrayList<>();
        ((BlockingQueue<Integer>) queue).drainTo(left);
        return left;
    }

    private static CompletableFuture<Void> run(SimNode node, Runnable work) {
        var done = new CompletableFuture<Void>();
        node.run("application", () -> {
            try {
                work.run();
                done.complete(null);
            } catch (Throwable e) {
                done.completeExceptionally(e);
            }
        });
        return done;
    }

    private static boolean is(byte[] message, int type) {
        return ByteBuffer.wrap(message).getShort() == type;
    }

    /** What a client without data asks, and what the primary then sends to the only backup. */
    private record Cost(int requests, int copies, long copiedBytes) {
        static Cost of(Simulation sim, Runnable work) {
            var requests = new AtomicInteger();
            var copies = new ArrayList<Integer>();
            sim.network().observeRequests(bytes -> {
                if (is(bytes, MapRequest.TYPE.id())) requests.incrementAndGet();
                if (is(bytes, Backup.TYPE.id())) copies.add(bytes.length);
            });
            work.run();
            sim.network().observeRequests(bytes -> {});
            return new Cost(
                    requests.get(),
                    copies.size(),
                    copies.stream().mapToLong(Integer::longValue).sum());
        }

        @Override
        public String toString() {
            return "%d | %d | %,d".formatted(requests, copies, copiedBytes);
        }
    }

    private static int batches(int elements) {
        return (elements + BATCH - 1) / BATCH;
    }

    /** Prints the table of the measures: requests, copies and bytes sent to the backup, for elements of 100 bytes. */
    @Test
    void aBatchIsOneRequestAndOneCopyOfTheQueue() {
        var table = new StringBuilder("operation | elements before | requests | copies | bytes copied\n");
        Seeds.runOne(29, QueueBatchSimulationTest::one, sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            byte[] value = new byte[100];
            for (int size : List.of(10, 100, 1000)) {
                BlockingQueue<byte[]> queue = client.memberApi().memberQueue("jobs-" + size);
                List<byte[]> values = Collections.nCopies(size, value);
                List<byte[]> taken = new ArrayList<>();

                Cost offers = Cost.of(sim, () -> values.forEach(queue::offer));
                Cost oneMore = Cost.of(sim, () -> queue.offer(value));
                Cost oneLess = Cost.of(sim, queue::poll);
                Cost polls = Cost.of(sim, () -> {
                    while (queue.poll() != null) taken.add(value);
                });
                assertEquals(size, taken.size());
                taken.clear();
                Cost addAll = Cost.of(sim, () -> queue.addAll(values));
                assertEquals(size, queue.size());
                Cost drainTo = Cost.of(sim, () -> queue.drainTo(taken));
                assertEquals(size, taken.size());
                queue.addAll(values);
                Cost clear = Cost.of(sim, queue::clear);
                assertTrue(queue.isEmpty());

                table.append("one offer | %d | %s\n".formatted(size, oneMore));
                table.append("one poll | %d | %s\n".formatted(size + 1, oneLess));
                table.append("%d offer | 0 | %s\n".formatted(size, offers));
                table.append("addAll of %d | 0 | %s\n".formatted(size, addAll));
                table.append("polls until empty | %d | %s\n".formatted(size, polls));
                table.append("drainTo | %d | %s\n".formatted(size, drainTo));

                assertEquals(new Cost(size + 1, size, polls.copiedBytes()), polls);
                assertEquals(new Cost(batches(size), batches(size), drainTo.copiedBytes()), drainTo);
                assertEquals(new Cost(batches(size), batches(size), addAll.copiedBytes()), addAll);
                assertEquals(drainTo, clear);
                assertTrue(oneLess.copiedBytes() > size * 100L, "one poll copies the whole queue");
                assertTrue(drainTo.copiedBytes() * Math.min(size, BATCH) < 2 * polls.copiedBytes(), table::toString);
                assertTrue(addAll.copiedBytes() * Math.min(size, BATCH) < 3 * offers.copiedBytes(), table::toString);
            }
            for (int size : List.of(10, 100, 1000)) {
                var topic = client.<byte[]>topic("news-" + size, 1000);
                List<byte[]> values = Collections.nCopies(size, value);
                Cost publishAll = Cost.of(sim, () -> topic.publishAll(values));
                Cost publish = Cost.of(sim, () -> topic.publish(value));
                var single = client.<byte[]>topic("news-by-one-" + size, 1000);
                Cost publishes = Cost.of(sim, () -> values.forEach(single::publish));
                table.append("one publish | %d | %s\n".formatted(size, publish));
                table.append("%d publish | 0 | %s\n".formatted(size, publishes));
                table.append("publishAll of %d | 0 | %s\n".formatted(size, publishAll));
                assertEquals(new Cost(1, 1, publishAll.copiedBytes()), publishAll);
            }
        });
        System.getLogger(QueueBatchSimulationTest.class.getName()).log(System.Logger.Level.INFO, table);
    }

    @Test
    void largeElementsTravelInBatchesOfABoundedSize() {
        Seeds.runOne(31, QueueBatchSimulationTest::one, sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            BlockingQueue<byte[]> queue = client.memberApi().memberQueue("files");
            var largest = new AtomicInteger();
            sim.network().observeRequests(bytes -> {
                if (is(bytes, MapRequest.TYPE.id())) largest.accumulateAndGet(bytes.length, Math::max);
            });
            sim.network().observeAnswers(bytes -> {
                if (is(bytes, MapResponse.TYPE.id())) largest.accumulateAndGet(bytes.length, Math::max);
            });
            List<byte[]> values = IntStream.range(0, 20)
                    .mapToObj(i -> new byte[i == 7 ? 1_500_000 : 200_000])
                    .toList();
            queue.addAll(values);
            assertTrue(largest.get() > 1_500_000 && largest.get() < 1_600_000, "the large one goes alone: " + largest);
            largest.set(0);
            List<byte[]> taken = new ArrayList<>();
            assertEquals(20, queue.drainTo(taken));
            assertTrue(largest.get() > 1_500_000 && largest.get() < 1_600_000, "the large one goes alone: " + largest);
            assertEquals(
                    values.stream().map(v -> v.length).toList(),
                    taken.stream().map(v -> v.length).toList());
        });
    }

    /** Nothing is taken a second time: the caller misses one batch, and only that one. */
    @Test
    void aLostAnswerCostsAtMostTheBatchInProgress() {
        Seeds.check(QueueBatchSimulationTest::one, sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var queue = jobs(client);
            int batch = (int) (sim.seed() % 4);
            for (boolean typed : List.of(false, true)) {
                queue.addAll(range(0, 500));
                var from = typed ? client.memberApi().memberQueue("jobs", Integer.MAX_VALUE, Integer.class) : queue;
                List<Integer> taken = new ArrayList<>();
                // A typed handle looks at each batch before it takes it.
                loseAnswer(sim, typed ? 2 * batch + 2 : batch + 1);
                assertThrows(UnknownOutcomeException.class, () -> from.drainTo(taken));
                assertEquals(range(0, BATCH * batch), taken, "the batches before it");
                assertEquals(range(Math.min(500, BATCH * (batch + 1)), 500), drained(queue), "all after it");
            }
        });
    }

    private static void loseAnswer(Simulation sim, int number) {
        var answers = new AtomicInteger();
        sim.network().dropAnswers(bytes -> is(bytes, MapResponse.TYPE.id()) && answers.incrementAndGet() == number);
    }

    @Test
    void theLostAnswerOfACheckIsAskedAgain() {
        Seeds.check(QueueBatchSimulationTest::one, sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            jobs(client).addAll(range(0, 500));
            var typed = client.memberApi().memberQueue("jobs", Integer.MAX_VALUE, Integer.class);
            loseAnswer(sim, 3);
            assertEquals(range(0, 500), drained(typed));
        });
    }

    /** A request that never arrives has the same unknown outcome, and takes nothing. */
    @Test
    void aLostRequestTakesNothing() {
        Seeds.check(QueueBatchSimulationTest::one, sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var queue = jobs(client);
            queue.addAll(range(0, 300));
            var requests = new AtomicInteger();
            sim.network()
                    .dropRequests((from, bytes) -> is(bytes, MapRequest.TYPE.id()) && requests.incrementAndGet() == 2);
            List<Integer> taken = new ArrayList<>();
            assertThrows(UnknownOutcomeException.class, () -> queue.drainTo(taken));
            sim.network().dropRequests(null);
            assertEquals(range(0, BATCH), taken);
            assertEquals(range(BATCH, 300), drained(queue));
        });
    }

    /**
     * Two members drain while a third one adds, and the member that holds the queue crashes. No element comes
     * twice, each reader gets its elements in order, and an element is missing only for a batch whose
     * outcome a caller was told to be unknown.
     */
    @Test
    void aCrashOfThePrimaryTakesNothingTwice() {
        Seeds.check(b -> b.nodes(n -> n.partitionCount(1).callTimeout(Duration.ofMillis(200))), sim -> {
            List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start(), sim.start());
            sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            SimNode primary = nodes.stream()
                    .filter(n -> n.node().partitions().isPrimary(0))
                    .findFirst()
                    .orElseThrow();
            List<SimNode> others = nodes.stream().filter(n -> n != primary).toList();

            Set<Integer> added = new HashSet<>(range(0, 2000));
            jobs(others.get(0)).addAll(range(0, 2000));
            Set<Integer> maybeAdded = new HashSet<>();
            var lostDrains = new AtomicInteger();
            boolean[] producing = {true};
            var producer = run(others.get(0), () -> {
                var queue = jobs(others.get(0));
                int next = 2000;
                for (int i = 0; i < 60; i++) {
                    // At most one batch per call: it enters whole or not at all.
                    var values = range(next, next += 1 + i * 37 % BATCH);
                    try {
                        queue.addAll(values);
                        added.addAll(values);
                    } catch (UnknownOutcomeException e) {
                        maybeAdded.addAll(values);
                    } catch (LegioException e) {
                        // Nothing was added: no owner answered.
                    }
                    others.get(0).sleep(Duration.ofMillis(5));
                }
                producing[0] = false;
            });
            List<List<Integer>> taken = List.of(new ArrayList<>(), new ArrayList<>());
            var readers = List.of(1, 2).stream()
                    .map(i -> run(others.get(i), () -> {
                        var queue = jobs(others.get(i));
                        List<Integer> mine = taken.get(i - 1);
                        boolean last = false;
                        while (!last) {
                            last = !producing[0];
                            try {
                                queue.drainTo(mine, 1 + mine.size() % 200);
                                if (!queue.isEmpty()) last = false;
                            } catch (UnknownOutcomeException e) {
                                lostDrains.incrementAndGet();
                                last = false;
                            } catch (LegioException e) {
                                last = false;
                            }
                            others.get(i).sleep(Duration.ofMillis(3));
                        }
                    }))
                    .toList();
            sim.await("some elements read", () -> taken.stream().allMatch(t -> t.size() > 200), MINUTE);
            // One seed in two: just after it took a batch, whose answer never leaves. The others: at any moment.
            boolean unanswered = sim.seed() % 2 == 1;
            if (unanswered) {
                var lost = new java.util.concurrent.atomic.AtomicBoolean();
                sim.network()
                        .dropAnswers(bytes -> is(bytes, MapResponse.TYPE.id())
                                && bytes.length > 500 // only the elements of a batch are that long
                                && lost.compareAndSet(false, true));
                sim.await("a lost answer", lost::get, MINUTE);
            }
            primary.crash();
            sim.result(producer, MINUTE);
            for (var reader : readers) sim.result(reader, MINUTE);

            var all = new ArrayList<Integer>();
            for (var mine : taken) {
                assertEquals(mine.stream().sorted().toList(), mine, "in the order of the queue");
                all.addAll(mine);
            }
            assertEquals(new HashSet<>(all).size(), all.size(), "taken twice");
            var missing = new HashSet<>(added);
            missing.removeAll(all);
            assertTrue(
                    missing.size() <= BATCH * lostDrains.get(), missing.size() + " lost, " + lostDrains + " unknown");
            all.removeAll(added);
            assertTrue(maybeAdded.containsAll(all), "never added");
            assertTrue(!unanswered || lostDrains.get() > 0 && !missing.isEmpty(), "the lost batch was told");
        });
    }

    @Test
    void aQueueTooSmallKeepsTheFirstElements() {
        Seeds.check(QueueBatchSimulationTest::one, sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            var queue = client.memberApi().<Integer>memberQueue("small", 200);
            queue.add(-1);
            assertThrows(IllegalStateException.class, () -> queue.addAll(range(0, 300)));
            assertEquals(0, queue.remainingCapacity());
            assertEquals(-1, queue.poll());
            assertEquals(range(0, 199), drained(queue));

            assertFalse(queue.addAll(List.of()));
            assertThrows(IllegalArgumentException.class, () -> queue.addAll(queue));
            assertThrows(NullPointerException.class, () -> queue.addAll(java.util.Arrays.asList(1, null)));
            assertTrue(queue.isEmpty());
            assertTrue(queue.addAll(range(0, 200)), "exactly full");
            List<Integer> three = new ArrayList<>();
            assertEquals(0, queue.drainTo(three, 0));
            assertEquals(3, queue.drainTo(three, 3));
            assertEquals(150, queue.drainTo(three, 150));
            assertEquals(range(0, 153), three);
            assertEquals(47, queue.size());
        });
    }

    /** A value that can no longer be read. */
    private static int unreadable = -1;

    private record Fragile(int value) implements Serializable {
        Fragile {
            if (value == unreadable) throw new IllegalStateException("unreadable " + value);
        }
    }

    @Test
    void anElementThatCannotBeHandedOverHoldsBackNoOther() {
        Seeds.runOne(37, QueueBatchSimulationTest::one, sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            var queue = client.memberApi().<Fragile>memberQueue("fragile");
            queue.addAll(List.of(new Fragile(1), new Fragile(2), new Fragile(3)));
            List<Fragile> taken = new ArrayList<>();
            unreadable = 2;
            try {
                assertThrows(RuntimeException.class, () -> queue.drainTo(taken));
            } finally {
                unreadable = -1;
            }
            assertEquals(List.of(new Fragile(1), new Fragile(3)), taken);
            assertTrue(queue.isEmpty());

            var numbers = jobs(client);
            numbers.addAll(range(0, 200));
            assertThrows(IllegalStateException.class, () -> numbers.drainTo(new ArrayBlockingQueue<>(5)));
            assertEquals(BATCH, numbers.peek(), "no other batch leaves");
        });
    }

    @Test
    void aTypedHandleLeavesTheFirstElementOfAnotherTypeAtTheHead() {
        Seeds.check(QueueBatchSimulationTest::one, sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            var mixed = client.memberApi().<Object>memberQueue("mixed");
            mixed.addAll(range(0, 150));
            mixed.addAll(List.of("text", 150));
            var numbers = client.memberApi().memberQueue("mixed", Integer.MAX_VALUE, Integer.class);
            List<Integer> taken = new ArrayList<>();
            assertEquals(140, numbers.drainTo(taken, 140));
            assertThrows(ClassCastException.class, () -> numbers.drainTo(taken));
            assertEquals(range(0, 150), taken);
            assertThrows(ClassCastException.class, numbers::clear);
            assertEquals("text", mixed.poll());
            assertEquals(1, numbers.drainTo(taken));
            assertEquals(150, taken.getLast());
            assertNull(mixed.poll());
        });
    }

    /** The first element checked by a typed handle can be taken by another reader before the batch leaves. */
    @Test
    void typedAndUntypedReadersShareTheElements() {
        Seeds.check(b -> b.nodes(n -> n.partitionCount(1)), sim -> {
            var nodes = List.of(sim.start(), sim.start(), sim.start());
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            jobs(nodes.getFirst()).addAll(range(0, 2000));
            List<Integer> polled = new ArrayList<>();
            List<List<Integer>> taken = List.of(new ArrayList<>(), new ArrayList<>());
            var work = new ArrayList<CompletableFuture<Void>>();
            for (int i = 0; i < 2; i++) {
                var node = nodes.get(i);
                var mine = taken.get(i);
                var typed = node.memberApi().memberQueue("jobs", Integer.MAX_VALUE, Integer.class);
                work.add(run(node, () -> {
                    while (typed.drainTo(mine, 40) > 0) {}
                }));
            }
            work.add(run(nodes.getLast(), () -> {
                for (Integer value; (value = jobs(nodes.getLast()).poll()) != null; ) polled.add(value);
            }));
            for (var one : work) sim.result(one, MINUTE);
            var all = new ArrayList<>(polled);
            taken.forEach(all::addAll);
            for (var mine : List.of(polled, taken.get(0), taken.get(1)))
                assertEquals(mine.stream().sorted().toList(), mine);
            assertEquals(range(0, 2000), all.stream().sorted().toList());
        });
    }
}
