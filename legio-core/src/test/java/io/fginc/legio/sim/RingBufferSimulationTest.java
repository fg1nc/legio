package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.api.LegioRingBuffer.Element;
import io.fginc.legio.api.SequenceGoneException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.data.DataMessages.MapResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * A ring buffer never gives a sequence twice, and tells a reader what it lost, while members write together,
 * join, leave, crash and are cut from one another.
 */
class RingBufferSimulationTest {
    private static final Duration MINUTE = Duration.ofMinutes(1);

    /** One partition: its owners are the owners of the buffer. */
    private static Simulation.Builder one(Simulation.Builder b) {
        return one(b, 1);
    }

    private static Simulation.Builder one(Simulation.Builder b, int backups) {
        return b.clockSkew(Duration.ofMillis(20))
                .nodes(n -> n.partitionCount(1).backupCount(backups).callTimeout(Duration.ofMillis(200)));
    }

    private static LegioRingBuffer<String> events(SimNode node, int capacity) {
        return node.memberApi().ringBuffer("events", capacity);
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

    private static SimNode primary(SimNode... nodes) {
        return List.of(nodes).stream()
                .filter(node -> node.node().partitions().isPrimary(0))
                .findFirst()
                .orElseThrow();
    }

    /** What every writer and reader learned: one value for each sequence. */
    private static final class Seen {
        final TreeMap<Long, String> values = new TreeMap<>();
        final TreeMap<Long, String> added = new TreeMap<>();

        void saw(long sequence, String value) {
            String before = values.putIfAbsent(sequence, value);
            assertTrue(before == null || before.equals(value), () -> sequence + " names " + before + " and " + value);
        }

        /** Adds once. False when the outcome is unknown. */
        boolean add(LegioRingBuffer<String> events, String value) {
            try {
                long sequence = events.add(value);
                assertFalse(values.containsKey(sequence) && added.containsKey(sequence), "given twice: " + sequence);
                saw(sequence, value);
                added.put(sequence, value);
                return true;
            } catch (UnknownOutcomeException lost) {
                return false;
            }
        }
    }

    /** One reader and its position. */
    private static final class Reader {
        final Seen seen;
        final List<Element<String>> elements = new ArrayList<>();
        final List<SequenceGoneException> gaps = new ArrayList<>();
        long position = LegioRingBuffer.OLDEST;

        Reader(Seen seen) {
            this.seen = seen;
        }

        /** Reads what there is. False at the end. */
        boolean read(LegioRingBuffer<String> events) {
            try {
                var batch = events.read(position, 7);
                for (var element : batch.elements()) {
                    seen.saw(element.sequence(), element.value());
                    if (!elements.isEmpty())
                        assertTrue(element.sequence() > elements.getLast().sequence());
                    elements.add(element);
                }
                position = batch.next();
                return !batch.elements().isEmpty();
            } catch (SequenceGoneException gone) {
                assertEquals(position, gone.requested());
                gaps.add(gone);
                position = gone.resumeAt();
                return true;
            }
        }

        void readAll(LegioRingBuffer<String> events) {
            while (read(events)) {}
        }

        /** Reads until {@code done}, whatever the network does. */
        void follow(SimNode node, LegioRingBuffer<String> events, AtomicBoolean done) {
            while (!done.get()) {
                try {
                    if (!read(events)) node.sleep(Duration.ofMillis(5));
                } catch (UnknownOutcomeException wrong) {
                    throw wrong;
                } catch (LegioException unavailable) {
                    if (unavailable instanceof SequenceGoneException) throw unavailable;
                    node.sleep(Duration.ofMillis(5));
                }
            }
        }

        List<String> values() {
            return elements.stream().map(Element::value).toList();
        }
    }

    @Test
    void writersAndReadersOverSeveralTurns() {
        Seeds.plus(653, 20270101271L, 20270101393L).check(b -> one(b).node("node-3", n -> n.liteMember(true)), sim -> {
            var a = sim.start();
            var b = sim.start();
            var lite = sim.start();
            sim.awaitMembers(3, a, b, lite);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            long epoch = a.node().partitions().epoch(0);
            int capacity = 16;
            int each = 5 * capacity;
            var seen = new Seen();
            var done = new AtomicBoolean();
            var quick = new Reader(seen);
            var slow = new Reader(seen);
            var reading = run(b, () -> quick.follow(b, events(b, capacity), done));
            var lagging = run(lite, () -> {
                while (!done.get()) {
                    slow.read(events(lite, capacity));
                    lite.sleep(Duration.ofMillis(300));
                }
            });
            var writers = List.of(a, lite).stream()
                    .map(node -> run(node, () -> {
                        for (int i = 0; i < each; i++) {
                            assertTrue(seen.add(events(node, capacity), node + "-" + i));
                            node.sleep(Duration.ofMillis(10));
                        }
                    }))
                    .toList();
            for (var writer : writers) sim.result(writer, MINUTE);
            done.set(true);
            sim.result(reading, MINUTE);
            sim.result(lagging, MINUTE);
            quick.readAll(events(a, capacity));
            slow.readAll(events(a, capacity));

            assertEquals(2 * each, seen.added.size());
            assertEquals(epoch, a.node().partitions().epoch(0), "the same primary all along");
            Long before = null;
            for (long sequence : seen.added.keySet()) {
                // A run ends with the numbers of its millisecond, and may start near the last one.
                if (before != null && (before + 1) % 65_536 != 0) assertEquals(before + 1, sequence, "the same run");
                before = sequence;
            }
            assertEquals(List.of(), quick.gaps);
            assertEquals(List.copyOf(seen.added.values()), quick.values());
            for (SimNode node : List.of(a, lite))
                assertEquals(
                        IntStream.range(0, each).mapToObj(i -> node + "-" + i).toList(),
                        quick.values().stream()
                                .filter(v -> v.startsWith(node + "-"))
                                .toList());
            assertFalse(slow.gaps.isEmpty(), "it was overtaken and told so");
            assertTrue(slow.elements.size() < quick.elements.size());
            var bounds = events(b, capacity).bounds();
            assertEquals(capacity, bounds.size());
            assertEquals(seen.added.lastKey(), bounds.tail());
        });
    }

    @Test
    void aCrashedPrimaryLosesNoAcknowledgedElement() {
        Seeds.check(RingBufferSimulationTest::one, sim -> {
            var nodes = new SimNode[] {sim.start(), sim.start(), sim.start()};
            sim.awaitMembers(3, nodes);
            SimulatedClusterTest.awaitRedundancy(sim, nodes[0], Redundancy.SAFE);
            SimNode primary = primary(nodes);
            var others = List.of(nodes).stream().filter(n -> n != primary).toList();
            SimNode writer = others.getFirst();
            SimNode follower = others.getLast();
            var seen = new Seen();
            var done = new AtomicBoolean();
            var reader = new Reader(seen);
            var reading = run(follower, () -> reader.follow(follower, events(follower, 500), done));
            var writing = run(writer, () -> {
                for (int i = 0; i < 100; i++) {
                    seen.add(events(writer, 500), "v" + i);
                    writer.sleep(Duration.ofMillis(5));
                }
            });
            sim.await("some elements", () -> seen.added.size() >= 20, MINUTE);
            long before = seen.values.lastKey();
            primary.crash();
            sim.result(writing, Duration.ofMinutes(5));
            sim.awaitMembers(2, writer, follower);
            done.set(true);
            sim.result(reading, MINUTE);
            reader.readAll(events(follower, 500));

            assertTrue(seen.added.lastKey() > before + 100, "the new primary started another run");
            assertTrue(reader.values().containsAll(seen.added.values()), "an acknowledged element was missed");
            for (var gone : reader.gaps)
                assertFalse(seen.added.containsKey(gone.requested() - 1), "told of a gap after a kept element");
            assertEquals(
                    List.copyOf(seen.added.values()),
                    events(writer, 500).read(LegioRingBuffer.OLDEST, 500).elements().stream()
                            .filter(e -> seen.added.containsKey(e.sequence()))
                            .map(Element::value)
                            .toList());
        });
    }

    @Test
    void membersThatJoinAndLeaveAreNoGapForAReader() {
        Seeds.check(RingBufferSimulationTest::one, sim -> {
            var a = sim.start();
            var b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var seen = new Seen();
            var done = new AtomicBoolean();
            var reader = new Reader(seen);
            var reading = run(b, () -> reader.follow(b, events(b, 1_000), done));
            var writing = run(b, () -> {
                for (int i = 0; i < 300; i++) {
                    assertTrue(seen.add(events(b, 1_000), "v" + i));
                    b.sleep(Duration.ofMillis(20));
                }
            });
            var c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            a.shutdown();
            sim.result(writing, Duration.ofMinutes(5));
            sim.awaitMembers(2, b, c);
            done.set(true);
            sim.result(reading, MINUTE);
            reader.readAll(events(c, 1_000));
            assertEquals(List.of(), reader.gaps);
            assertEquals(IntStream.range(0, 300).mapToObj(i -> "v" + i).toList(), reader.values());
        });
    }

    @Test
    void afterTheLossOfEveryCopyTheSequencesGoOn() {
        Seeds.check(b -> one(b, 0), sim -> {
            var nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start()));
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            var seen = new Seen();
            var reader = new Reader(seen);
            for (int turn = 0; turn < 3; turn++) {
                SimNode primary = primary(nodes.toArray(SimNode[]::new));
                for (int i = 0; i < 10; i++) assertTrue(seen.add(events(primary, 5), turn + "-" + i));
                reader.readAll(events(primary, 5));
                long last = seen.added.lastKey();
                assertEquals(last + 1, reader.position);
                if (nodes.size() == 1) break;
                nodes.remove(primary);
                primary.crash();
                sim.awaitMembers(nodes.size(), nodes.toArray(SimNode[]::new));
                SimNode next = nodes.getFirst();
                sim.await(
                        "an owner",
                        () -> nodes.stream().anyMatch(n -> n.node().partitions().isPrimary(0)),
                        MINUTE);
                var gone = assertThrows(
                        SequenceGoneException.class, () -> events(next, 5).read(reader.position, 5));
                assertEquals(0, gone.oldest());
                assertEquals(0, gone.resumeAt());
                assertEquals(0, events(next, 5).bounds().size());
            }
            assertEquals(30, seen.added.size());
        });
    }

    @Test
    void twoSidesOfACutNeverGiveTheSameSequence() {
        Seeds.check(RingBufferSimulationTest::one, sim -> {
            var nodes = new SimNode[] {sim.start(), sim.start(), sim.start()};
            sim.awaitMembers(3, nodes);
            SimulatedClusterTest.awaitRedundancy(sim, nodes[0], Redundancy.SAFE);
            SimNode alone = primary(nodes);
            var others = List.of(nodes).stream().filter(n -> n != alone).toList();
            SimNode other = others.getFirst();
            var seen = new Seen();
            for (int i = 0; i < 5; i++) assertTrue(seen.add(events(alone, 50), "before" + i));
            var here = new Reader(seen);
            var there = new Reader(seen);
            here.readAll(events(alone, 50));
            there.readAll(events(other, 50));

            sim.partition(List.of(alone), others);
            // At once, then once each side has its own members: the primary keeps its term, then changes it.
            for (int i = 0; i < 5; i++) seen.add(events(alone, 50), "alone" + i);
            sim.awaitMembers(1, alone);
            sim.awaitMembers(2, other, others.getLast());
            for (int i = 0; i < 10; i++) {
                seen.add(events(alone, 50), "left" + i);
                seen.add(events(other, 50), "right" + i);
                here.readAll(events(alone, 50));
                there.readAll(events(other, 50));
            }
            assertTrue(here.elements.size() >= 15 && there.elements.size() == 15);
            assertEquals(List.of(), there.gaps, "the backup had every acknowledged element");

            sim.heal();
            sim.awaitMembers(3, nodes);
            SimulatedClusterTest.awaitRedundancy(sim, other, Redundancy.SAFE);
            assertTrue(seen.add(events(alone, 50), "after"));
            here.readAll(events(alone, 50));
            there.readAll(events(other, 50));
            assertEquals("after", here.values().getLast());
            assertEquals("after", there.values().getLast());
            assertEquals(1, here.gaps.size() + there.gaps.size(), "one side lost its elements, and is told");
        });
    }

    @Test
    void lostMessagesGiveNoSequenceTwice() {
        Seeds.check(RingBufferSimulationTest::one, sim -> {
            var nodes = new SimNode[] {sim.start(), sim.start(), sim.start()};
            sim.awaitMembers(3, nodes);
            SimulatedClusterTest.awaitRedundancy(sim, nodes[0], Redundancy.SAFE);
            var seen = new Seen();
            var readers = List.of(new Reader(seen), new Reader(seen));
            sim.network().lossRate(0.1);
            for (int i = 0; i < 120; i++) {
                SimNode node = nodes[i % 3];
                try {
                    seen.add(events(node, 8), "v" + i);
                    if (i % 2 == 0) readers.get(i % 4 / 2).read(events(nodes[(i + 1) % 3], 8));
                } catch (UnknownOutcomeException wrong) {
                    throw wrong;
                } catch (LegioException unavailable) {
                    // The read got no answer: the next one asks again from the same position.
                }
                sim.runFor(Duration.ofMillis(5));
            }
            sim.network().lossRate(0);
            sim.awaitMembers(3, nodes);
            SimulatedClusterTest.awaitRedundancy(sim, nodes[0], Redundancy.SAFE);
            assertTrue(seen.added.size() > 40, () -> "too few additions: " + seen.added.size());
            assertTrue(seen.add(events(nodes[0], 8), "last"));
            for (var reader : readers) {
                reader.readAll(events(nodes[1], 8));
                assertEquals("last", reader.values().getLast());
            }
        });
    }

    @Test
    void aLostAnswerIsReportedAndTheElementIsThere() {
        Seeds.check(b -> one(b).node("node-3", n -> n.liteMember(true)), sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var events = events(client, 4);
            var lost = new AtomicBoolean(true);
            sim.network()
                    .dropAnswers(bytes -> ByteBuffer.wrap(bytes).getShort() == MapResponse.TYPE.id()
                            && lost.compareAndSet(false, true));

            lost.set(false);
            assertThrows(UnknownOutcomeException.class, () -> events.add("x"));
            assertTrue(lost.get());
            assertEquals(1, events.bounds().size(), "sent once, and added");

            lost.set(false);
            assertEquals("x", events.readOne(0).value(), "a read is asked again");
            assertTrue(lost.get());
        });
    }

    @Test
    void aWaitingReaderSurvivesTheCrashOfThePrimary() {
        Seeds.check(RingBufferSimulationTest::one, sim -> {
            var nodes = new SimNode[] {sim.start(), sim.start(), sim.start()};
            sim.awaitMembers(3, nodes);
            SimulatedClusterTest.awaitRedundancy(sim, nodes[0], Redundancy.SAFE);
            SimNode primary = primary(nodes);
            var others = List.of(nodes).stream().filter(n -> n != primary).toList();
            long next = events(primary, 4).add("before") + 1;
            var found = new CompletableFuture<Element<String>>();
            run(others.getFirst(), () -> {
                while (!found.isDone()) {
                    try {
                        found.complete(events(others.getFirst(), 4).readOne(next, MINUTE));
                    } catch (InterruptedException e) {
                        found.completeExceptionally(e);
                    } catch (LegioException unavailable) {
                        others.getFirst().sleep(Duration.ofMillis(50));
                    }
                }
            });
            sim.runFor(Duration.ofSeconds(1));
            primary.crash();
            sim.awaitMembers(2, others.toArray(SimNode[]::new));
            sim.runFor(Duration.ofSeconds(5));
            assertFalse(found.isDone());
            long added = events(others.getLast(), 4).add("after");
            assertTrue(added > next);
            assertEquals(new Element<>(added, "after"), sim.result(found, Duration.ofSeconds(2)));
        });
    }
}
