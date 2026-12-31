package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.EntryEvent.Type;
import io.fginc.legio.EntryListener;
import io.fginc.legio.EventsLost;
import io.fginc.legio.Redundancy;
import io.fginc.legio.ReplicatedMap;
import io.fginc.legio.api.ItemEvent;
import io.fginc.legio.api.ItemListener;
import io.fginc.legio.api.LegioException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** Listeners of the replicated maps, the sets and the queues, over many seeds ({@link Seeds}). */
class SimulatedCollectionListenerTest {
    private static final Duration SOON = Duration.ofSeconds(10);
    private static final Duration CONVERGE = Duration.ofSeconds(30);

    private static Duration seconds(int n) {
        return Duration.ofSeconds(n);
    }

    private static final class Items implements ItemListener<String> {
        final List<String> seen = new ArrayList<>();
        final List<Long> lost = new ArrayList<>();

        @Override
        public void onEvent(ItemEvent<String> event) {
            seen.add((event.type() == ItemEvent.Type.ADDED ? "+" : "-") + event.value());
        }

        @Override
        public void onLost(long count) {
            lost.add(count);
        }
    }

    /** Follows a map from its events only; fails on an event that does not fit what came before. */
    private static final class Mirror implements EntryListener<String, String> {
        final Map<String, String> content = new HashMap<>();
        final List<Type> types = new ArrayList<>();
        final List<String> broken = new ArrayList<>();
        long lost;

        @Override
        public void onEvent(EntryEvent<String, String> e) {
            types.add(e.type());
            String held = content.get(e.key());
            boolean added = e.type() == Type.ADDED;
            if (added != (held == null) || !added && !held.equals(e.oldValue())) broken.add(e + " after " + held);
            if (e.newValue() == null) content.remove(e.key());
            else content.put(e.key(), e.newValue());
        }

        @Override
        public void onLost(EventsLost loss) {
            assertEquals(-1, loss.partition());
            lost += loss.count();
        }

        void assertShows(Map<String, String> map) {
            assertEquals(List.of(), broken);
            assertEquals(0, lost);
            assertEquals(Map.copyOf(map), content);
        }
    }

    private static EntryEvent<String, String> event(Type type, String key, String before, String after) {
        return new EntryEvent<>(type, "m", key, before, after);
    }

    @Test
    void aReplicatedMapTellsTheChangesOfItsOwnCopy() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            ReplicatedMap<String, String> onA = a.replicatedMap("m");
            ReplicatedMap<String, String> onB = b.replicatedMap("m");
            var local = new SimulatedEntryListenerTest.Recorder<String, String>();
            var remote = new SimulatedEntryListenerTest.Recorder<String, String>();
            var keysOnly = new SimulatedEntryListenerTest.Recorder<String, String>();
            var one = new SimulatedEntryListenerTest.Recorder<String, String>();
            onA.addEntryListener(local, true);
            var registration = onB.addEntryListener(remote, true);
            onB.addEntryListener(keysOnly, false);
            onB.addEntryListener("other", one, true);
            var expected = List.of(
                    event(Type.ADDED, "k", null, "1"),
                    event(Type.UPDATED, "k", "1", "2"),
                    event(Type.REMOVED, "k", "2", null),
                    event(Type.ADDED, "other", null, "x"));

            onA.put("k", "1");
            sim.await("the first", () -> remote.size() == 1, SOON);
            onA.put("k", "2");
            onA.put("k", "2");
            sim.await("the second", () -> remote.size() == 2, SOON);
            onA.remove("k");
            onA.remove("absent");
            sim.await("the third", () -> remote.size() == 3, SOON);
            onA.put("other", "x");
            sim.await("all", () -> remote.size() == 4 && local.size() == 4 && one.size() == 1, SOON);
            assertEquals(expected, local.events());
            assertEquals(expected, remote.events());
            assertEquals(expected.subList(3, 4), one.events());
            assertEquals(event(Type.UPDATED, "k", null, null), keysOnly.events().get(1));

            registration.close();
            registration.close();
            onA.clear();
            sim.await("the clear", () -> one.size() == 2, SOON);
            sim.runFor(seconds(5));
            assertEquals(4, remote.size(), "a closed listener gets nothing");
            assertEquals(5, keysOnly.size());
            assertTrue(remote.lost().isEmpty() && keysOnly.lost().isEmpty());
        });
    }

    @Test
    void aPredicateShowsTheEntriesThatMatchAsAMapOfTheirOwn() {
        Seeds.check(sim -> {
            ReplicatedMap<String, String> map = sim.start().replicatedMap("m");
            var big = new SimulatedEntryListenerTest.Recorder<String, String>();
            var keysOnly = new SimulatedEntryListenerTest.Recorder<String, String>();
            var refused = new SimulatedEntryListenerTest.Recorder<String, String>();
            map.addEntryListener((k, v) -> v.length() > 1, big, true);
            map.addEntryListener((k, v) -> v.length() > 1, keysOnly, false);
            map.addEntryListener(
                    (k, v) -> {
                        throw new IllegalStateException("refused");
                    },
                    refused,
                    true);
            map.put("k", "1");
            map.put("k", "10");
            map.put("k", "11");
            map.put("k", "2");
            map.remove("k");
            map.put("t", "12", seconds(1));
            sim.await(
                    "the expiry",
                    () -> big.size() == 5
                            && keysOnly.size() == 5
                            && refused.lost().size() == 7,
                    SOON);
            assertEquals(
                    List.of(
                            event(Type.ADDED, "k", null, "10"),
                            event(Type.UPDATED, "k", "10", "11"),
                            event(Type.REMOVED, "k", "11", null),
                            event(Type.ADDED, "t", null, "12"),
                            event(Type.EXPIRED, "t", "12", null)),
                    big.events());
            assertTrue(keysOnly.events().stream().allMatch(e -> e.oldValue() == null && e.newValue() == null));
            assertEquals(0, refused.size());
            assertEquals(7, refused.lost().size(), "each change that the predicate could not judge is a loss");
        });
    }

    @Test
    void concurrentWritesAndCutsLeaveEveryListenerWithWhatItsCopyShows() {
        Seeds.check(b -> b.clockSkew(Duration.ofMillis(500)), sim -> {
            List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start());
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            List<ReplicatedMap<String, String>> maps = new ArrayList<>();
            List<Mirror> mirrors = new ArrayList<>();
            for (SimNode node : nodes) {
                maps.add(node.replicatedMap("m"));
                mirrors.add(new Mirror());
                maps.getLast().addEntryListener(mirrors.getLast(), true);
            }
            for (int step = 0; step < 120; step++) {
                if (step == 40) sim.partition(nodes.subList(2, 3), nodes.subList(0, 2));
                if (step == 80) sim.heal();
                var map = maps.get(step % 3);
                String key = "k" + step * 7 % 5;
                if (step % 4 == 3) map.remove(key);
                else if (step % 5 == 1) map.put(key, "v" + step, Duration.ofMillis(700));
                else map.put(key, "v" + step);
                sim.runFor(Duration.ofMillis(step % 3 * 40));
            }
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            sim.await(
                    "the same content everywhere",
                    () -> maps.stream().map(Map::copyOf).distinct().count() == 1,
                    CONVERGE);
            sim.runFor(seconds(5));
            for (int i = 0; i < 3; i++) mirrors.get(i).assertShows(maps.get(i));

            // The members go on comparing their copies: nothing changes, nothing is told.
            var before = mirrors.stream().map(m -> m.types.size()).toList();
            sim.runFor(Duration.ofMinutes(2));
            assertEquals(before, mirrors.stream().map(m -> m.types.size()).toList());
        });
    }

    @Test
    void anExpiryIsToldOnceByEachCopyWithItsLastValue() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            ReplicatedMap<String, String> onA = a.replicatedMap("m");
            ReplicatedMap<String, String> onB = b.replicatedMap("m");
            var near = new SimulatedEntryListenerTest.Recorder<String, String>();
            var far = new SimulatedEntryListenerTest.Recorder<String, String>();
            onA.addEntryListener(near, true);
            onB.addEntryListener(far, true);
            onA.put("k", "v", seconds(10));
            onA.put("rewritten", "v", seconds(10));
            sim.await("b holds both", () -> onB.size() == 2, SOON);
            onA.put("rewritten", "kept");
            sim.await("b holds the rewrite", () -> "kept".equals(onB.get("rewritten")), SOON);
            // Nothing can tell b: its own clock ends the entry.
            sim.partition(List.of(a), List.of(b));
            sim.runFor(seconds(5));
            assertEquals(3, near.size(), "no event before the deadline");
            assertEquals(3, far.size());
            sim.runFor(seconds(7));
            for (var seen : List.of(near, far)) {
                assertEquals(4, seen.size());
                assertEquals(event(Type.EXPIRED, "k", "v", null), seen.events().get(3));
            }

            sim.heal();
            sim.awaitMembers(2, a, b);
            sim.runFor(Duration.ofMinutes(15));
            assertEquals(4, near.size(), "a reconnection brings nothing back");
            assertEquals(4, far.size());

            // Written again after the deadline and before the entry is freed: the expiry comes first.
            onA.put("again", "1", Duration.ofMillis(1));
            sim.runFor(Duration.ofMillis(1));
            onA.put("again", "2");
            sim.await("the rewrite", () -> near.size() == 7, SOON);
            assertEquals(
                    List.of(
                            event(Type.ADDED, "again", null, "1"),
                            event(Type.EXPIRED, "again", "1", null),
                            event(Type.ADDED, "again", null, "2")),
                    near.events().subList(4, 7));
        });
    }

    @Test
    void aMemberThatJoinsTellsWhatItReceivesAndOnlyTheExpiriesItSaw() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            ReplicatedMap<String, String> onA = a.replicatedMap("m");
            onA.put("gone", "1", seconds(1));
            onA.put("short", "2", seconds(60));
            onA.put("kept", "3");
            sim.runFor(seconds(5));
            SimNode b = sim.start();
            ReplicatedMap<String, String> onB = b.replicatedMap("m");
            var mirror = new Mirror();
            onB.addEntryListener(mirror, true);
            sim.await("b catches up", () -> onB.size() == 2, CONVERGE);
            sim.runFor(Duration.ofMinutes(2));
            // What b already held when it registered was read, not told.
            assertFalse(mirror.types.contains(Type.REMOVED));
            assertFalse(mirror.content.containsKey("gone"));
            assertEquals(1, mirror.types.stream().filter(Type.EXPIRED::equals).count());
            assertEquals(Map.of("kept", "3"), Map.copyOf(onB));
        });
    }

    @Test
    void aSetTellsThePresenceOfItsElements() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            Set<String> onA = a.crdtSet("s");
            Set<String> onB = b.crdtSet("s");
            var near = new Items();
            var far = new Items();
            var bare = new Items();
            a.memberApi().addSetListener("s", near, true);
            var registration = b.memberApi().addSetListener("s", far, true);
            b.memberApi().addSetListener("s", bare, false);
            onA.add("x");
            sim.await("x on b", () -> onB.contains("x"), SOON);
            onB.add("x"); // both have added it
            onB.add("y");
            sim.await("y on a", () -> onA.contains("y"), SOON);
            onA.remove("y");
            sim.await("y gone from b", () -> !onB.contains("y"), SOON);
            sim.runFor(seconds(20));
            assertEquals(List.of("+x", "+y", "-y"), near.seen);
            assertEquals(near.seen, far.seen);
            assertEquals(List.of("+null", "+null", "-null"), bare.seen);

            // Removed on one side of a cut, added again on the other: the addition wins and nothing moves there.
            sim.partition(List.of(a), List.of(b));
            onA.remove("x");
            onB.add("x");
            sim.runFor(seconds(5));
            sim.heal();
            sim.awaitMembers(2, a, b);
            sim.await("x back on a", () -> onA.contains("x"), CONVERGE);
            sim.runFor(seconds(5));
            assertEquals(List.of("-x", "+x"), near.seen.subList(3, 5));
            assertEquals(3, far.seen.size());

            registration.close();
            onA.add("z");
            sim.await("z on b", () -> onB.contains("z"), SOON);
            sim.runFor(seconds(1));
            assertEquals(3, far.seen.size(), "a closed listener gets nothing");
            assertTrue(near.lost.isEmpty() && far.lost.isEmpty());
        });
    }

    @Test
    void aSlowListenerLosesEventsInOnePieceAndDelaysNobody() {
        Seeds.runOne(5, b -> b, sim -> {
            SimNode node = sim.start();
            ReplicatedMap<String, String> map = node.replicatedMap("m");
            List<String> slow = new ArrayList<>();
            var fast = new Mirror();
            map.addEntryListener(
                    new EntryListener<>() {
                        @Override
                        public void onEvent(EntryEvent<String, String> event) {
                            if (slow.isEmpty()) node.sleep(seconds(30));
                            slow.add(event.key());
                        }

                        @Override
                        public void onLost(EventsLost loss) {
                            slow.add("lost " + loss.count() + " of " + loss.map());
                        }
                    },
                    false);
            map.addEntryListener(fast, true);
            map.put("first", "v");
            sim.runFor(seconds(1));
            for (int i = 0; i < 10_250; i++) {
                map.put("k" + i, "v");
                if (i % 1000 == 0) sim.runFor(Duration.ofMillis(1));
            }
            sim.runFor(seconds(5));
            assertTrue(slow.isEmpty());
            fast.assertShows(map);
            sim.runFor(seconds(40));
            map.put("last", "v");
            sim.runFor(seconds(1));
            assertEquals(1 + 10_000 + 1 + 1, slow.size());
            assertEquals("k9999", slow.get(10_000));
            assertEquals(List.of("lost 250 of m", "last"), slow.subList(10_001, 10_003));
        });
    }

    private static Simulation.Builder queues(Simulation.Builder b) {
        return b.nodes(n -> n.partitionCount(7)).node("node-3", n -> n.liteMember(true));
    }

    @Test
    void aQueueTellsWhatEntersAndLeavesInItsOrder() {
        Seeds.check(SimulatedCollectionListenerTest::queues, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode lite = sim.start();
            sim.awaitMembers(3, a, b, lite);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var queue = a.memberApi().<String>memberQueue("jobs", 3);
            queue.offer("before");
            var items = new Items();
            var bare = new Items();
            var registration = lite.memberApi().addQueueListener("jobs", items, true);
            b.memberApi().addQueueListener("jobs", bare, false);
            assertTrue(items.seen.isEmpty());

            queue.addAll(List.of("1", "2"));
            assertFalse(queue.offer("full"));
            assertEquals("before", b.memberApi().<String>memberQueue("jobs", 3).poll());
            queue.offer("1"); // an equal element is another element
            assertEquals("1", queue.poll());
            queue.clear();
            assertNull(queue.poll());
            sim.await("the events", () -> items.seen.size() == 7 && bare.seen.size() == 7, SOON);
            assertEquals(List.of("+1", "+2", "-before", "+1", "-1", "-2", "-1"), items.seen);
            assertTrue(items.lost.isEmpty() && bare.lost.isEmpty());

            registration.close();
            queue.offer("after");
            sim.runFor(seconds(2));
            assertFalse(items.seen.contains("+after"));
        });
    }

    @Test
    void anEventOfAQueueCarriesOnlyTheElementsConcerned() {
        var bytes = new AtomicLong();
        Seeds.runOne(17, SimulatedCollectionListenerTest::queues, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode lite = sim.start();
            sim.awaitMembers(3, a, b, lite);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var queue = a.memberApi().<String>memberQueue("jobs", 1000);
            queue.addAll(java.util.Collections.nCopies(500, "x".repeat(1024)));
            var items = new Items();
            lite.memberApi().addQueueListener("jobs", items, true);
            sim.network().observeRequests(sent -> {
                if (ByteBuffer.wrap(sent).getShort() == io.fginc.legio.internal.data.EventMessages.Events.TYPE.id())
                    bytes.addAndGet(sent.length);
            });
            for (int i = 0; i < 10; i++) {
                queue.offer("y".repeat(1024));
                queue.poll();
            }
            sim.await("the events", () -> items.seen.size() == 20, SOON);
        });
        assertTrue(bytes.get() > 20 * 1024 && bytes.get() < 40 * 1024, bytes + " bytes of events");
    }

    @Test
    void aBatchOnAQueueIsToldElementByElement() {
        var bytes = new AtomicLong();
        Seeds.runOne(19, SimulatedCollectionListenerTest::queues, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode lite = sim.start();
            sim.awaitMembers(3, a, b, lite);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var queue = a.memberApi().<String>memberQueue("jobs", 1000);
            queue.addAll(java.util.Collections.nCopies(500, "x".repeat(1024)));
            queue.offer("last");
            var items = new Items();
            lite.memberApi().addQueueListener("jobs", items, true);
            sim.network().observeRequests(sent -> {
                if (ByteBuffer.wrap(sent).getShort() == io.fginc.legio.internal.data.EventMessages.Events.TYPE.id())
                    bytes.addAndGet(sent.length);
            });
            var taken = new ArrayList<String>();
            queue.drainTo(taken, 10);
            sim.await("the first events", () -> items.seen.size() == 10, SOON);
            assertTrue(bytes.get() > 10 * 1024 && bytes.get() < 15 * 1024, bytes + " bytes: not the whole queue");

            var added = java.util.stream.IntStream.range(0, 300)
                    .mapToObj(Integer::toString)
                    .toList();
            queue.addAll(added);
            queue.drainTo(taken);
            sim.await("the events", () -> items.seen.size() == 801 + 300, SOON);
            var expected = new ArrayList<String>();
            taken.subList(0, 10).forEach(v -> expected.add("-" + v));
            added.forEach(v -> expected.add("+" + v));
            taken.subList(10, taken.size()).forEach(v -> expected.add("-" + v));
            assertEquals(expected, items.seen);
            assertTrue(items.lost.isEmpty());
        });
    }

    /** Each acknowledged change is told, or a loss is; what the listener was told adds up when nothing was lost. */
    @Test
    void theLossOfThePrimaryOfAQueueIsNeverSilent() {
        Seeds.check(b -> b.nodes(n -> n.partitionCount(1)), sim -> {
            List<SimNode> nodes = List.of(sim.start(), sim.start(), sim.start());
            sim.awaitMembers(3, nodes.toArray(SimNode[]::new));
            SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
            SimNode primary = nodes.stream()
                    .filter(n -> n.node().partitions().isPrimary(0))
                    .findFirst()
                    .orElseThrow();
            List<SimNode> others = nodes.stream().filter(n -> n != primary).toList();
            var items = new Items();
            others.get(1).memberApi().addQueueListener("jobs", items, true);
            Set<String> acknowledged = new HashSet<>();
            boolean[] done = {false};
            others.get(0).run("writer", () -> {
                var queue = others.get(0).memberApi().<String>memberQueue("jobs");
                for (int i = 0; i < 200; i++) {
                    try {
                        if (i % 3 == 2) {
                            String taken = queue.poll();
                            if (taken != null) acknowledged.add("-" + taken);
                        } else if (queue.offer("v" + i)) {
                            acknowledged.add("+v" + i);
                        }
                    } catch (LegioException unknown) {
                        // Neither known done nor known refused.
                    }
                }
                done[0] = true;
            });
            sim.await("some changes", () -> items.seen.size() > 30, CONVERGE);
            primary.crash();
            sim.await("the writer ends", () -> done[0], Duration.ofMinutes(2));
            sim.runFor(seconds(10));
            var missing = new HashSet<>(acknowledged);
            missing.removeAll(items.seen);
            assertTrue(missing.isEmpty() || !items.lost.isEmpty(), "missing without a word: " + missing);
            assertTrue(acknowledged.size() > 100);
        });
    }
}
