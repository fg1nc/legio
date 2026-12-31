package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.MapInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioList;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.data.DataMessages.MapResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.ConcurrentModificationException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * A list keeps one order for all, and a traversal never skips nor repeats an element without saying so, while
 * members write together, join, leave, crash and are cut from one another.
 */
class ListSimulationTest {
    private static final Duration MINUTE = Duration.ofMinutes(1);

    /** One partition: its owners are the owners of the list. */
    private static Simulation.Builder one(Simulation.Builder b) {
        return one(b, 1);
    }

    private static Simulation.Builder one(Simulation.Builder b, int backups) {
        return b.nodes(n -> n.partitionCount(1).backupCount(backups).callTimeout(Duration.ofMillis(200)));
    }

    private static LegioList<String> steps(SimNode node) {
        return node.memberApi().list("steps");
    }

    private static List<String> all(SimNode node) {
        return steps(node).page(null, LegioList.MAX_SIZE).elements();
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

    private static SimNode[] three(Simulation sim) {
        var nodes = new SimNode[] {sim.start(), sim.start(), sim.start()};
        sim.awaitMembers(3, nodes);
        SimulatedClusterTest.awaitRedundancy(sim, nodes[0], Redundancy.SAFE);
        return nodes;
    }

    private static List<String> of(List<String> elements, String writer) {
        return elements.stream().filter(e -> e.startsWith(writer)).toList();
    }

    private static List<String> written(String writer, int count) {
        return IntStream.range(0, count).mapToObj(i -> writer + i).toList();
    }

    /** What one writer sent, and what it learned. Each element is sent once. */
    private static final class Writer {
        final List<String> acknowledged = new ArrayList<>();
        final List<String> unknown = new ArrayList<>();

        void write(String element, Runnable call) {
            try {
                call.run();
                acknowledged.add(element);
            } catch (UnknownOutcomeException lost) {
                unknown.add(element);
            }
        }

        /** Every acknowledged element is there once, the others once at most, in the order they were sent. */
        void check(List<String> found) {
            var expected = new ArrayList<>(found);
            expected.removeAll(unknown);
            assertEquals(acknowledged, expected);
            assertEquals(new HashSet<>(found).size(), found.size(), () -> "added twice: " + found);
            var sent = new ArrayList<String>();
            sent.addAll(acknowledged);
            sent.addAll(unknown);
            sent.sort(java.util.Comparator.comparingInt(ListSimulationTest::number));
            sent.retainAll(found);
            assertEquals(sent, found);
        }
    }

    private static int number(String element) {
        return Integer.parseInt(element.substring(1));
    }

    /** Reads the whole list by small pages, again and again, and starts again when told that elements moved. */
    private static final class Traveller {
        final SimNode node;
        int complete;
        int restarted;

        Traveller(SimNode node) {
            this.node = node;
        }

        List<String> traverse() {
            while (true) {
                var read = new ArrayList<String>();
                String cursor = null;
                try {
                    do {
                        var page = steps(node).page(cursor, 3);
                        assertTrue(page.elements().size() == 3 || !page.hasNext(), "no progress");
                        read.addAll(page.elements());
                        cursor = page.next();
                        if (cursor != null) node.sleep(Duration.ofMillis(3));
                    } while (cursor != null);
                    complete++;
                    return read;
                } catch (ConcurrentModificationException moved) {
                    restarted++;
                    node.sleep(Duration.ofMillis(3));
                } catch (UnknownOutcomeException wrong) {
                    throw wrong;
                } catch (LegioException unavailable) {
                    node.sleep(Duration.ofMillis(5));
                }
            }
        }
    }

    @Test
    void writersAtBothEndsAgreeOnOneOrder() {
        Seeds.check(b -> one(b).node("node-3", n -> n.liteMember(true)), sim -> {
            var a = sim.start();
            var b = sim.start();
            var lite = sim.start();
            sim.awaitMembers(3, a, b, lite);
            int count = 40;
            var writers = List.of(
                    run(a, () -> {
                        for (String e : written("a", count)) {
                            int index = steps(a).add(e);
                            assertTrue(index >= number(e), "its own elements are before it");
                        }
                    }),
                    run(b, () -> written("b", count).forEach(e -> steps(b).add(e))),
                    run(lite, () -> written("l", count).forEach(e -> steps(lite).add(0, e))),
                    run(lite, () -> {
                        for (int i = 0; i < count; i++) steps(lite).add("same");
                    }));
            for (var writer : writers) sim.result(writer, MINUTE);
            var found = all(b);
            assertEquals(found, all(a));
            assertEquals(found, all(lite));
            assertEquals(4 * count, found.size());
            assertEquals(4 * count, steps(a).size());
            assertEquals(written("a", count), of(found, "a"));
            assertEquals(written("b", count), of(found, "b"));
            assertEquals(written("l", count).reversed(), found.subList(0, count), "each one went before the others");
            assertEquals(count, of(found, "same").size(), "duplicates are kept");
        });
    }

    @Test
    void eachElementIsTakenOnce() {
        Seeds.check(ListSimulationTest::one, sim -> {
            var nodes = three(sim);
            for (String e : written("v", 90)) steps(nodes[0]).add(e);
            var taken = new ArrayList<List<String>>();
            var takers = new ArrayList<CompletableFuture<Void>>();
            for (SimNode node : nodes) {
                var mine = new ArrayList<String>();
                taken.add(mine);
                takers.add(run(node, () -> {
                    while (true) {
                        try {
                            mine.add(steps(node).remove(0));
                        } catch (IndexOutOfBoundsException empty) {
                            return;
                        }
                    }
                }));
            }
            for (var taker : takers) sim.result(taker, MINUTE);
            var everything = taken.stream().flatMap(List::stream).toList();
            assertEquals(90, everything.size());
            assertEquals(Set.copyOf(written("v", 90)), Set.copyOf(everything));
            for (var mine : taken)
                assertEquals(
                        mine.stream().map(ListSimulationTest::number).sorted().toList(),
                        mine.stream().map(ListSimulationTest::number).toList());
            var info = sim.result(nodes[1].clusterInfo(), Duration.ofSeconds(10));
            assertEquals(0, info.maps().stream().mapToLong(MapInfo::entries).sum(), "an empty list keeps an entry");
        });
    }

    @Test
    void eachReplacedElementIsGivenBackOnce() {
        Seeds.check(ListSimulationTest::one, sim -> {
            var nodes = three(sim);
            steps(nodes[0]).add("first");
            var previous = new ArrayList<String>();
            var writers = new ArrayList<CompletableFuture<Void>>();
            for (SimNode node : nodes)
                writers.add(run(node, () -> {
                    for (int i = 0; i < 30; i++) previous.add(steps(node).set(0, node + "-" + i));
                }));
            for (var writer : writers) sim.result(writer, MINUTE);
            previous.add(steps(nodes[0]).get(0));
            assertEquals(91, previous.size());
            assertEquals(91, new HashSet<>(previous).size(), "a value was replaced twice, and another one lost");
        });
    }

    @Test
    void aCrashedPrimaryKeepsTheOrderAndRepeatsNothing() {
        Seeds.check(ListSimulationTest::one, sim -> {
            var nodes = three(sim);
            SimNode primary = primary(nodes);
            var others = List.of(nodes).stream().filter(n -> n != primary).toList();
            var last = new Writer();
            var first = new Writer();
            var traveller = new Traveller(others.getLast());
            var done = new AtomicBoolean();
            var writing = run(others.getFirst(), () -> {
                for (int i = 0; i < 80; i++) {
                    String end = "e" + i;
                    String front = "f" + i;
                    last.write(end, () -> steps(others.getFirst()).add(end));
                    first.write(front, () -> steps(others.getFirst()).add(0, front));
                    others.getFirst().sleep(Duration.ofMillis(5));
                }
            });
            var reading = run(others.getLast(), () -> {
                while (!done.get()) {
                    var seen = traveller.traverse();
                    assertEquals(new HashSet<>(seen).size(), seen.size(), () -> "repeated: " + seen);
                    others.getLast().sleep(Duration.ofMillis(3));
                }
            });
            sim.await("some elements", () -> last.acknowledged.size() >= 20, MINUTE);
            primary.crash();
            sim.result(writing, Duration.ofMinutes(5));
            sim.awaitMembers(2, others.toArray(SimNode[]::new));
            done.set(true);
            sim.result(reading, MINUTE);
            var found = all(others.getLast());
            assertEquals(found, all(others.getFirst()));
            last.check(of(found, "e"));
            first.check(of(found, "f").reversed());
            assertEquals(of(found, "f").size(), found.indexOf("e0"), "insertions stay before the additions");
            assertTrue(traveller.restarted > 0);
            assertEquals(found, traveller.traverse());
        });
    }

    /** With additions at the end only, a traversal goes on: only a change of primary makes it start again. */
    @Test
    void membersThatJoinAndLeaveKeepTheListAndItsTraversals() {
        Seeds.check(ListSimulationTest::one, sim -> {
            var a = sim.start();
            var b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            int count = 200;
            var acknowledged = new ArrayList<String>();
            var done = new AtomicBoolean();
            var writing = run(b, () -> {
                for (String e : written("v", count)) {
                    assertEquals(acknowledged.size(), steps(b).add(e));
                    acknowledged.add(e);
                    b.sleep(Duration.ofMillis(20));
                }
            });
            var traveller = new Traveller(b);
            var reading = run(b, () -> {
                while (!done.get()) {
                    int before = acknowledged.size();
                    var seen = traveller.traverse();
                    assertEquals(written("v", seen.size()), seen, "skipped or repeated");
                    assertTrue(seen.size() >= before, "missed what was there before it started");
                    b.sleep(Duration.ofMillis(3));
                }
            });
            sim.await("some traversals", () -> traveller.complete > 5, MINUTE);
            assertEquals(0, traveller.restarted, "additions at the end stop nobody");
            var c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            a.shutdown();
            sim.result(writing, Duration.ofMinutes(5));
            sim.awaitMembers(2, b, c);
            done.set(true);
            sim.result(reading, MINUTE);
            assertEquals(written("v", count), all(c));
            assertEquals(written("v", count), all(b));
        });
    }

    @Test
    void aCursorOfTheLosingSideOfACutIsRefused() {
        Seeds.check(ListSimulationTest::one, sim -> {
            var nodes = three(sim);
            SimNode alone = primary(nodes);
            var others = List.of(nodes).stream().filter(n -> n != alone).toList();
            SimNode other = others.getFirst();
            for (String e : written("v", 5)) steps(alone).add(e);
            String common = steps(other).page(null, 2).next();

            sim.partition(List.of(alone), others);
            // At once, then once each side has its own members: the primary keeps its term, then changes it.
            for (String e : written("p", 5)) {
                try {
                    steps(alone).add(e);
                } catch (UnknownOutcomeException noBackup) {
                    // added here, or not
                }
            }
            sim.awaitMembers(1, alone);
            sim.awaitMembers(2, other, others.getLast());
            int longer = (int) (sim.seed() % 2) * 5;
            // The last write decides which side stays.
            boolean leftLast = sim.seed() / 2 % 2 == 0;
            if (leftLast)
                for (String e : written("r", 15 - longer)) steps(other).add(e);
            for (String e : written("l", 5 + longer)) steps(alone).add(e);
            if (!leftLast)
                for (String e : written("r", 15 - longer)) steps(other).add(e);
            var left = all(alone);
            var right = all(other);
            // Each has read one element that the other side does not have.
            String here = steps(alone).page(null, 6).next();
            String there = steps(other).page(null, 6).next();
            assertNotNull(here);
            assertNotNull(there);

            sim.heal();
            sim.awaitMembers(3, nodes);
            for (SimNode node : nodes) SimulatedClusterTest.awaitRedundancy(sim, node, Redundancy.SAFE);
            var kept = all(alone);
            for (SimNode node : nodes) assertEquals(kept, all(node));
            assertTrue(kept.equals(left) || kept.equals(right), () -> "one side is kept whole: " + kept);
            boolean leftWins = kept.equals(left);
            var read = steps(other).page(leftWins ? here : there, 100);
            assertEquals(kept.subList(6, kept.size()), read.elements(), "the side that stays goes on");
            for (SimNode node : nodes)
                assertThrows(
                        ConcurrentModificationException.class, () -> steps(node).page(leftWins ? there : here, 100));
            // The elements read before the cut are the same on both sides: either answer is right.
            try {
                assertEquals(
                        kept.subList(2, kept.size()),
                        steps(alone).page(common, 100).elements());
            } catch (ConcurrentModificationException moved) {
                assertEquals(kept, new Traveller(alone).traverse());
            }
        });
    }

    @Test
    void afterTheLossOfEveryCopyNoCursorGoesOn() {
        Seeds.check(b -> one(b, 0), sim -> {
            var nodes = three(sim);
            SimNode primary = primary(nodes);
            var others = List.of(nodes).stream().filter(n -> n != primary).toList();
            for (String e : written("v", 10)) steps(primary).add(e);
            String cursor = steps(primary).page(null, 4).next();
            assertEquals(
                    written("v", 10).subList(4, 10),
                    steps(primary).page(cursor, 10).elements());
            primary.crash();
            sim.awaitMembers(2, others.toArray(SimNode[]::new));
            sim.await(
                    "an owner",
                    () -> others.stream().anyMatch(n -> n.node().partitions().isPrimary(0)),
                    MINUTE);
            SimNode next = others.getFirst();
            assertEquals(0, steps(next).size());
            assertThrows(
                    ConcurrentModificationException.class, () -> steps(next).page(cursor, 10));
            for (int i = 0; i < 10; i++) assertEquals(i, steps(next).add("w" + i));
            assertThrows(
                    ConcurrentModificationException.class, () -> steps(next).page(cursor, 10));
            assertEquals(written("w", 10), all(next));
        });
    }

    @Test
    void lostMessagesNeverRepeatAWrite() {
        Seeds.check(ListSimulationTest::one, sim -> {
            var nodes = three(sim);
            var writer = new Writer();
            sim.network().lossRate(0.1);
            for (int i = 0; i < 120; i++) {
                String element = "v" + i;
                writer.write(element, () -> steps(nodes[number(element) % 3]).add(element));
                sim.runFor(Duration.ofMillis(5));
            }
            sim.network().lossRate(0);
            sim.awaitMembers(3, nodes);
            SimulatedClusterTest.awaitRedundancy(sim, nodes[0], Redundancy.SAFE);
            var found = all(nodes[0]);
            assertEquals(new HashSet<>(found).size(), found.size(), () -> "added twice: " + found);
            var expected = new ArrayList<>(found);
            expected.sort(java.util.Comparator.comparingInt(ListSimulationTest::number));
            assertEquals(expected, found, "one caller, one order");
        });
    }

    @Test
    void aLostAnswerIsReportedAndNothingIsSentAgain() {
        Seeds.check(b -> one(b).node("node-3", n -> n.liteMember(true)), sim -> {
            var a = sim.start();
            var b = sim.start();
            var client = sim.start();
            sim.awaitMembers(3, a, b, client);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var steps = steps(client);
            var lost = new AtomicBoolean(true);
            sim.network()
                    .dropAnswers(bytes -> ByteBuffer.wrap(bytes).getShort() == MapResponse.TYPE.id()
                            && lost.compareAndSet(false, true));

            lost.set(false);
            assertThrows(UnknownOutcomeException.class, () -> steps.add("x"));
            assertTrue(lost.get());
            assertEquals(1, steps.size(), "added once");
            lost.set(false);
            assertThrows(UnknownOutcomeException.class, () -> steps.add(0, "y"));
            assertEquals(List.of("y", "x"), all(client));
            lost.set(false);
            assertThrows(UnknownOutcomeException.class, () -> steps.set(1, "z"));
            assertEquals(List.of("y", "z"), all(client));
            lost.set(false);
            assertThrows(UnknownOutcomeException.class, () -> steps.remove(0));
            assertEquals(List.of("z"), all(client), "removed once");

            lost.set(false);
            assertEquals("z", steps.get(0), "a read is asked again");
            assertTrue(lost.get());
            lost.set(false);
            assertThrows(IndexOutOfBoundsException.class, () -> steps.get(1), "a read is asked again");
            assertTrue(lost.get());
        });
    }
}
