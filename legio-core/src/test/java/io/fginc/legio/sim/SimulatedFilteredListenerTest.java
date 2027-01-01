package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.EntryEvent.Type;
import io.fginc.legio.EntryPredicate;
import io.fginc.legio.EventsLost;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.ListenerRegistration;
import io.fginc.legio.MapConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.query.Predicates;
import io.fginc.legio.sim.SimulatedEntryListenerTest.Recorder;
import io.fginc.legio.spi.KeyProvider;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * Listeners of one key and of a predicate: what they receive, that the primary sends nothing else, and
 * that a change left out is never taken for a loss, nor a loss for a change left out.
 */
class SimulatedFilteredListenerTest {

    /** Type of the message that carries events to a subscriber. */
    private static final short EVENTS = 92;

    private static final short SUBSCRIBE = 90;

    /** Names the subscriptions of a member to another, every second. */
    private static final short RENEW = 99;

    private static final EntryPredicate<String, Integer> EVEN = (key, value) -> value % 2 == 0;

    /** Three data members and a lite one, which holds nothing: the primary is always remote. */
    private record Cluster(Simulation sim, List<SimNode> data, SimNode lite) {}

    private static UnaryOperator<Simulation.Builder> withLite(UnaryOperator<LegioConfig.Builder> nodes) {
        return b -> b.nodes(nodes).node("node-4", c -> c.liteMember(true));
    }

    private static Cluster cluster(Simulation sim) {
        List<SimNode> data = List.of(sim.start(), sim.start(), sim.start());
        SimNode lite = sim.start();
        sim.awaitMembers(4, data.get(0), data.get(1), data.get(2), lite);
        SimulatedClusterTest.awaitRedundancy(sim, data.getFirst(), Redundancy.SAFE);
        return new Cluster(sim, data, lite);
    }

    private static EntryEvent<String, Integer> event(Type type, String key, Integer before, Integer after) {
        return new EntryEvent<>(type, "m", key, before, after);
    }

    @Test
    void oneKeyIsFollowedFromBeforeItsCreationThroughRemovalExpiryAndCreationAgain() {
        Seeds.runOne(11, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> followed = c.lite().map("m");
            Recorder<String, Integer> recorder = new Recorder<>();
            Recorder<String, Integer> keysOnly = new Recorder<>();
            ListenerRegistration registration = followed.addEntryListener("k", recorder, true);
            followed.addEntryListener("k", keysOnly, false);

            LegioMap<String, Integer> map = c.data().get(1).map("m");
            for (int i = 1; i <= 20; i++) map.put("other-" + i, i); // interleaved writes on other keys
            map.put("k", 1);
            map.put("other-1", 100);
            map.put("k", 2);
            map.remove("other-2");
            map.remove("k");
            map.remove("k"); // absent: no event
            map.put("k", 3);
            map.put("k", 4, Duration.ofMillis(300));
            map.put("other-3", 300);
            sim.await("expiry", () -> recorder.size() == 6 && keysOnly.size() == 6, Duration.ofSeconds(20));
            map.put("k", 5);
            sim.await("events", () -> recorder.size() == 7 && keysOnly.size() == 7, Duration.ofSeconds(10));

            assertEquals(
                    List.of(
                            event(Type.ADDED, "k", null, 1),
                            event(Type.UPDATED, "k", 1, 2),
                            event(Type.REMOVED, "k", 2, null),
                            event(Type.ADDED, "k", null, 3),
                            event(Type.UPDATED, "k", 3, 4),
                            event(Type.EXPIRED, "k", 4, null),
                            event(Type.ADDED, "k", null, 5)),
                    recorder.events());
            assertEquals(
                    recorder.events().stream()
                            .map(e -> event(e.type(), e.key(), null, null))
                            .toList(),
                    keysOnly.events());
            registration.close();
            map.put("k", 6);
            sim.await("the listener still open", () -> keysOnly.size() == 8, Duration.ofSeconds(10));
            assertEquals(7, recorder.size(), "a closed listener gets nothing");
            assertEquals(List.of(), recorder.lost());
            assertEquals(List.of(), keysOnly.lost());
        });
    }

    @Test
    void anEvictionReachesTheListenersThatFollowTheEntry() {
        Seeds.runOne(
                12, withLite(c -> c.map("m", MapConfig.builder().maxSize(271).build())), sim -> {
                    Cluster c = cluster(sim);
                    LegioMap<String, Integer> map = c.lite().map("m");
                    Recorder<String, Integer> one = new Recorder<>();
                    Recorder<String, Integer> small = new Recorder<>();
                    map.addEntryListener("k", one, true);
                    map.addEntryListener((key, value) -> value < 0, small, true);
                    map.put("k", -1);
                    for (String other : neighbours(c.lite(), "k", 12)) map.set(other, 1);
                    sim.await("eviction", () -> one.size() == 2 && small.size() == 2, Duration.ofSeconds(20));
                    assertEquals(
                            event(Type.EVICTED, "k", -1, null), one.events().getLast());
                    assertEquals(one.events(), small.events());
                });
    }

    @Test
    void aPredicateGivesTheChangesOfTheEntriesThatMatchSeenAsAMapOfTheirOwn() {
        Seeds.runOne(13, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> followed = c.lite().map("m");
            Recorder<String, Integer> recorder = new Recorder<>();
            Recorder<String, Integer> keysOnly = new Recorder<>();
            followed.addEntryListener(EVEN, recorder, true);
            followed.addEntryListener(EVEN, keysOnly, false);

            LegioMap<String, Integer> map = c.data().get(1).map("m");
            map.put("k", 1); // does not match
            map.put("k", 2); // enters
            map.put("k", 4); // stays
            map.put("k", 5); // leaves
            map.put("k", 7); // stays out
            map.remove("k"); // from outside
            map.put("k", 6); // created inside
            map.remove("k"); // from inside
            map.put("k", 8, Duration.ofMillis(300));
            sim.await("events", () -> recorder.size() == 7 && keysOnly.size() == 7, Duration.ofSeconds(20));
            map.put("k", 9, Duration.ofMillis(300)); // expires outside
            sim.runFor(Duration.ofSeconds(5));

            assertEquals(
                    List.of(
                            event(Type.ADDED, "k", null, 2),
                            event(Type.UPDATED, "k", 2, 4),
                            event(Type.REMOVED, "k", 4, null),
                            event(Type.ADDED, "k", null, 6),
                            event(Type.REMOVED, "k", 6, null),
                            event(Type.ADDED, "k", null, 8),
                            event(Type.EXPIRED, "k", 8, null)),
                    recorder.events());
            assertEquals(
                    List.of(Type.ADDED, Type.UPDATED, Type.REMOVED, Type.ADDED, Type.REMOVED, Type.ADDED, Type.EXPIRED),
                    keysOnly.events().stream().map(EntryEvent::type).toList());
            assertTrue(keysOnly.events().stream().allMatch(e -> e.oldValue() == null && e.newValue() == null));
            assertEquals(List.of(), recorder.lost());
            assertEquals(List.of(), keysOnly.lost());
        });
    }

    @Test
    void theConditionsOfQueriesFilterListenersToo() {
        Seeds.runOne(14, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            Recorder<String, Integer> recorder = new Recorder<>();
            c.lite().<String, Integer>map("m").addEntryListener(Predicates.where("this >= 10"), recorder, true);
            LegioMap<String, Integer> map = c.data().getFirst().map("m");
            map.put("a", 9);
            map.put("b", 10);
            sim.await("event", () -> recorder.size() == 1, Duration.ofSeconds(10));
            assertEquals(List.of(event(Type.ADDED, "b", null, 10)), recorder.events());
        });
    }

    /** Counts messages, not calls: a filter applied by the subscriber would pass every other test. */
    @Test
    void aChangeLeftOutIsNotSent() {
        Seeds.runOne(15, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> followed = c.lite().map("m");
            Recorder<String, Integer> one = new Recorder<>();
            Recorder<String, Integer> even = new Recorder<>();
            followed.addEntryListener("k", one, true);
            followed.addEntryListener(EVEN, even, true);
            sim.runFor(Duration.ofSeconds(3)); // the opening of the streams
            AtomicInteger sent = new AtomicInteger();
            sim.network().observeRequests(bytes -> {
                if (ByteBuffer.wrap(bytes).getShort() == EVENTS) sent.incrementAndGet();
            });
            LegioMap<String, Integer> map = c.data().getFirst().map("m");
            for (int i = 0; i < 200; i++) map.put("other-" + i % 50, 2 * i + 1);
            sim.runFor(Duration.ofSeconds(5));
            assertEquals(0, sent.get(), "messages for changes no listener selected");
            assertEquals(0, map.stats().events());

            map.put("k", 1);
            sim.await("event", () -> one.size() == 1, Duration.ofSeconds(10));
            assertEquals(1, sent.get());
            map.put("other-1", 2);
            sim.await("event", () -> even.size() == 1, Duration.ofSeconds(10));
            assertEquals(2, sent.get());
            sim.network().observeRequests(bytes -> {});
        });
    }

    /** The members are told every second which listeners there are: in one message each, however many. */
    @Test
    void theListenersOfAMemberAreRenewedTogether() {
        Seeds.runOne(20, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> followed = c.lite().map("m");
            List<Recorder<String, Integer>> recorders = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                Recorder<String, Integer> recorder = new Recorder<>();
                followed.addEntryListener("k" + i, recorder, true);
                recorders.add(recorder);
            }
            sim.runFor(Duration.ofSeconds(2));
            AtomicInteger registrations = new AtomicInteger();
            AtomicInteger renewals = new AtomicInteger();
            sim.network().observeRequests(bytes -> {
                short type = ByteBuffer.wrap(bytes).getShort();
                if (type == SUBSCRIBE) registrations.incrementAndGet();
                if (type == RENEW) renewals.incrementAndGet();
            });
            sim.runFor(Duration.ofSeconds(10));
            sim.network().observeRequests(bytes -> {});
            assertEquals(0, registrations.get(), "every member knows every listener");
            assertTrue(renewals.get() >= 27 && renewals.get() <= 33, renewals + " messages to 3 members in 10 s");
            for (int i = 0; i < 30; i++)
                c.data().getFirst().<String, Integer>map("m").put("k" + i, i);
            sim.await("events", () -> recorders.stream().allMatch(r -> r.size() == 1), Duration.ofSeconds(10));
        });
    }

    /** Two listeners of one key beside one of a neighbour: each opens, hears and closes on its own. */
    @Test
    void listenersOfTheSameKeyAreIndependent() {
        Seeds.check(withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> followed = c.lite().map("m");
            String key = keyOwnedBy(c.data().getLast());
            String other = neighbours(c.lite(), key, 1).getFirst();
            Recorder<String, Integer> first = new Recorder<>();
            Recorder<String, Integer> second = new Recorder<>();
            Recorder<String, Integer> beside = new Recorder<>();
            ListenerRegistration one = followed.addEntryListener(key, first, true);
            ListenerRegistration two = followed.addEntryListener(key, second, true);
            followed.addEntryListener(other, beside, true);
            LegioMap<String, Integer> map = c.data().getFirst().map("m");
            map.put(key, 1);
            map.put(other, 10);
            sim.await("both", () -> first.size() == 1 && second.size() == 1, Duration.ofSeconds(10));
            one.close();
            map.put(key, 2);
            sim.await("the one left", () -> second.size() == 2, Duration.ofSeconds(10));
            two.close();
            map.put(key, 3);
            Recorder<String, Integer> third = new Recorder<>();
            followed.addEntryListener(key, third, true);
            map.put(key, 4);
            c.data().getLast().shutdown(); // the next primary has the listeners by key too
            sim.awaitMembers(3, c.data().get(0), c.data().get(1), c.lite());
            map.put(key, 5);
            map.put(other, 11);
            sim.await("the new one", () -> third.size() == 2 && beside.size() == 2, Duration.ofSeconds(20));
            sim.runFor(Duration.ofSeconds(3));
            assertEquals(List.of(event(Type.ADDED, key, null, 1)), first.events());
            assertEquals(List.of(event(Type.ADDED, key, null, 1), event(Type.UPDATED, key, 1, 2)), second.events());
            assertEquals(List.of(event(Type.UPDATED, key, 3, 4), event(Type.UPDATED, key, 4, 5)), third.events());
            assertEquals(
                    List.of(event(Type.ADDED, other, null, 10), event(Type.UPDATED, other, 10, 11)), beside.events());
            for (var recorder : List.of(first, second, third, beside)) assertEquals(List.of(), recorder.lost());
        });
    }

    /** The subscriber checks the key itself: members that send every change must not show those of other keys. */
    @Test
    void aMemberThatIgnoresTheFilterDoesNotShowOtherKeys() {
        Seeds.runOne(16, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> map = c.lite().map("m");
            AtomicInteger cleared = new AtomicInteger();
            sim.network().rewriteRequests(bytes -> {
                if (ByteBuffer.wrap(bytes).getShort() != SUBSCRIBE) return bytes;
                cleared.incrementAndGet();
                return withoutFilter(bytes, "followed");
            });
            Recorder<String, Integer> one = new Recorder<>();
            map.addEntryListener("followed", one, true);
            for (int i = 0; i < 20; i++) map.put("other-" + i, i);
            map.put("followed", 1);
            map.put("followed", 2);
            sim.await("events", () -> one.size() >= 2, Duration.ofSeconds(10));
            sim.runFor(Duration.ofSeconds(3));
            sim.network().rewriteRequests(null);
            assertTrue(cleared.get() > 0);
            assertTrue(map.stats().events() > 2, "the members sent every change");
            assertEquals(
                    List.of(event(Type.ADDED, "followed", null, 1), event(Type.UPDATED, "followed", 1, 2)),
                    one.events());
        });
    }

    /** The same subscription for every key: kind 1, the length of the key and the key become kind 0. */
    private static byte[] withoutFilter(byte[] subscribe, String key) {
        byte[] text = key.getBytes(StandardCharsets.UTF_8);
        ByteBuffer in = ByteBuffer.wrap(subscribe);
        int end = subscribe.length;
        while (!Arrays.equals(subscribe, end - text.length, end, text, 0, text.length)) end--;
        int kind = end - text.length - Integer.BYTES - 1;
        while (subscribe[kind] != 1 || kind + 1 + Integer.BYTES + in.getInt(kind + 1) != end) kind--;
        return ByteBuffer.allocate(subscribe.length - (end - kind - 1))
                .put(subscribe, 0, kind)
                .put((byte) 0)
                .put(subscribe, end, subscribe.length - end)
                .array();
    }

    /** The new primary knows of 30 changes, none selected: nothing to report, and the listener goes on. */
    @Test
    void changesLeftOutAreNotReportedLostByTheNextPrimary() {
        Seeds.check(withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> map = c.lite().map("m");
            String key = keyOwnedBy(c.data().getLast());
            Recorder<String, Integer> one = new Recorder<>();
            Recorder<String, Integer> even = new Recorder<>();
            map.addEntryListener(key, one, true);
            map.addEntryListener(EVEN, even, true);
            map.put(key, 2);
            sim.await("first events", () -> one.size() == 1 && even.size() == 1, Duration.ofSeconds(10));
            List<String> neighbours = neighbours(c.lite(), key, 3);
            for (int i = 0; i < 30; i++) map.put(neighbours.get(i % 3), 2 * i + 1);
            c.data().getLast().crash();
            sim.awaitMembers(3, c.data().get(0), c.data().get(1), c.lite());
            SimulatedClusterTest.awaitRedundancy(sim, c.lite(), Redundancy.SAFE);
            for (int i = 0; i < 30; i++) map.put(neighbours.get(i % 3), 2 * i + 1);
            map.put(key, 4);
            sim.await("later events", () -> one.size() == 2 && even.size() == 2, Duration.ofSeconds(20));
            sim.runFor(Duration.ofSeconds(5));
            assertEquals(event(Type.UPDATED, key, 2, 4), one.events().getLast());
            assertEquals(one.events(), even.events());
            assertEquals(List.of(), one.lost());
            assertEquals(List.of(), even.lost());
        });
    }

    /**
     * The primary replicates its writes, cannot reach the subscriber, and crashes: the next one reports
     * as many losses as there were selected changes, whatever else was written in the partition.
     */
    @Test
    void aSelectedChangeThatNeverCameIsReportedLostAndCounted() {
        Seeds.check(withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            SimNode primary = c.data().getLast();
            LegioMap<String, Integer> map = c.lite().map("m");
            String key = keyOwnedBy(primary);
            Recorder<String, Integer> one = new Recorder<>();
            Recorder<String, Integer> even = new Recorder<>();
            map.addEntryListener(key, one, true);
            map.addEntryListener(EVEN, even, true);
            map.put(key, 2);
            sim.await("first events", () -> one.size() == 1 && even.size() == 1, Duration.ofSeconds(10));

            sim.partition(List.of(c.lite()), List.of(primary)); // too short for the members to notice
            AtomicBoolean written = new AtomicBoolean();
            List<String> neighbours = neighbours(primary, key, 2);
            primary.run("writes", () -> {
                LegioMap<String, Integer> there = primary.map("m");
                for (int i = 1; i <= 5; i++) {
                    there.put(key, 2 + i); // 3, 4, 5, 6, 7: five of the key; in, out, in, out, in for EVEN
                    there.put(neighbours.get(i % 2), 2 * i + 1);
                }
                written.set(true);
            });
            sim.await("writes", written::get, Duration.ofMillis(900));
            primary.crash();
            sim.awaitMembers(3, c.data().get(0), c.data().get(1), c.lite());
            sim.await("losses", () -> !one.lost().isEmpty() && !even.lost().isEmpty(), Duration.ofSeconds(30));
            map.put(key, 100);
            sim.await("later events", () -> one.size() == 2 && even.size() == 2, Duration.ofSeconds(20));

            int partition = map.partitionOf(key);
            assertEquals(List.of(new EventsLost("m", partition, 5)), one.lost());
            // 2→3 leaves, 3→4 enters, 4→5 leaves, 5→6 enters, 6→7 leaves
            assertEquals(List.of(new EventsLost("m", partition, 5)), even.lost());
            assertEquals(event(Type.UPDATED, key, 7, 100), one.events().getLast());
            assertEquals(event(Type.ADDED, key, null, 100), even.events().getLast());
        });
    }

    /** A member that joins gets the filtered subscriptions, and how far they went, with its copies. */
    @Test
    void aMemberThatJoinsFiltersFromItsFirstChange() {
        Seeds.check(withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> map = c.lite().map("m");
            Map<String, Recorder<String, Integer>> followed = new HashMap<>();
            for (int i = 0; i < 20; i++) {
                Recorder<String, Integer> recorder = new Recorder<>();
                map.addEntryListener("k" + i, recorder, true);
                followed.put("k" + i, recorder);
            }
            Recorder<String, Integer> even = new Recorder<>();
            map.addEntryListener(EVEN, even, true);
            for (int i = 0; i < 200; i++) map.put("k" + i % 40, 2 * i);
            SimNode joiner = sim.start();
            for (int i = 200; i < 400; i++) map.put("k" + i % 40, 2 * i);
            sim.awaitMembers(5, joiner, c.lite());
            SimulatedClusterTest.awaitRedundancy(sim, c.lite(), Redundancy.SAFE);
            for (int i = 400; i < 600; i++) map.put("k" + i % 40, 2 * i);
            sim.await(
                    "events",
                    () -> even.size() == 600 && followed.values().stream().allMatch(r -> r.size() == 15),
                    Duration.ofSeconds(20));
            assertEquals(List.of(), even.lost());
            for (var one : followed.entrySet()) {
                assertEquals(List.of(), one.getValue().lost());
                assertTrue(
                        one.getValue().events().stream().allMatch(e -> e.key().equals(one.getKey())));
            }
        });
    }

    /**
     * An entry whose lifetime gets shorter takes a place in the map's stream, for the near caches. Filtered
     * listeners get no message for it, and neither they nor the next primary take it for a loss.
     */
    @Test
    void aShorterLifetimeIsNeitherSentNorCounted() {
        Seeds.plus(496, 687).check(withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> map = c.lite().map("m");
            String key = keyOwnedBy(c.data().getLast());
            String neighbour = neighbours(c.lite(), key, 1).getFirst();
            Recorder<String, Integer> one = new Recorder<>();
            Recorder<String, Integer> even = new Recorder<>();
            map.addEntryListener(key, one, true);
            map.addEntryListener(EVEN, even, true);
            map.put(key, 2);
            map.put(neighbour, 1);
            sim.await("first events", () -> one.size() == 1 && even.size() == 1, Duration.ofSeconds(10));
            sim.runFor(Duration.ofSeconds(1));

            AtomicInteger sent = new AtomicInteger();
            sim.network().observeRequests(bytes -> {
                if (ByteBuffer.wrap(bytes).getShort() == EVENTS) sent.incrementAndGet();
            });
            for (int hours = 9; hours > 0; hours--) {
                assertTrue(map.setTtl(key, Duration.ofHours(hours)));
                assertTrue(map.setTtl(neighbour, Duration.ofHours(hours)));
            }
            sim.runFor(Duration.ofSeconds(3));
            sim.network().observeRequests(bytes -> {});
            assertEquals(0, sent.get(), "messages for changes of lifetime");

            map.put(key, 4); // the same primary: a place given to a lifetime would leave a hole here
            sim.await("next events", () -> one.size() == 2 && even.size() == 2, Duration.ofSeconds(10));
            Recorder<String, Integer> all = new Recorder<>();
            map.addEntryListener(all, true);
            map.setTtl(key, Duration.ofHours(2));
            map.setTtl(key, Duration.ofHours(1));
            c.data().getLast().crash();
            sim.awaitMembers(3, c.data().get(0), c.data().get(1), c.lite());
            SimulatedClusterTest.awaitRedundancy(sim, c.lite(), Redundancy.SAFE);
            assertTrue(map.setTtl(key, Duration.ofMillis(500)));
            sim.await("expiry", () -> one.size() == 3 && even.size() == 3 && all.size() == 1, Duration.ofSeconds(30));
            sim.runFor(Duration.ofSeconds(5));

            assertEquals(
                    List.of(
                            event(Type.ADDED, key, null, 2),
                            event(Type.UPDATED, key, 2, 4),
                            event(Type.EXPIRED, key, 4, null)),
                    one.events());
            assertEquals(one.events(), even.events());
            assertEquals(List.of(event(Type.EXPIRED, key, 4, null)), all.events());
            for (var recorder : List.of(one, even, all)) assertEquals(List.of(), recorder.lost());
        });
    }

    /** The data members forgot a subscriber they thought gone: what it missed meanwhile is reported. */
    @Test
    void aSubscriberCutOffForLongHearsThatItMayHaveMissedChanges() {
        Seeds.check(withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            Recorder<String, Integer> one = new Recorder<>();
            Recorder<String, Integer> even = new Recorder<>();
            c.lite().<String, Integer>map("m").addEntryListener("k", one, true);
            c.lite().<String, Integer>map("m").addEntryListener(EVEN, even, true);
            LegioMap<String, Integer> map = c.data().getFirst().map("m");
            map.put("k", 2);
            sim.await("first events", () -> one.size() == 1 && even.size() == 1, Duration.ofSeconds(10));
            sim.partition(List.of(c.lite()), c.data());
            sim.awaitMembers(3, c.data().toArray(SimNode[]::new));
            map.put("k", 4);
            sim.heal();
            sim.awaitMembers(4, c.data().get(0), c.data().get(1), c.data().get(2), c.lite());
            sim.runFor(Duration.ofSeconds(10));
            for (var recorder : List.of(one, even)) {
                assertTrue(
                        recorder.events().contains(event(Type.UPDATED, "k", 2, 4))
                                || !recorder.lost().isEmpty(),
                        "the change made while cut off is neither seen nor reported");
            }
            map.put("k", 6);
            sim.await(
                    "events again",
                    () -> one.events().getLast().newValue() == 6
                            && even.events().getLast().newValue() == 6,
                    Duration.ofSeconds(10));
        });
    }

    /** More selected changes than a queue keeps: the oldest are counted, no more and no less. */
    @Test
    void whatAFullQueueDropsIsCounted() {
        Seeds.runOne(
                16,
                b -> b.nodes(c -> c.backupCount(0).partitionCount(8)).node("node-2", c -> c.liteMember(true)),
                sim -> {
                    SimNode data = sim.start();
                    SimNode lite = sim.start();
                    sim.awaitMembers(2, data, lite);
                    LegioMap<String, Integer> map = data.map("m");
                    Recorder<String, Integer> even = new Recorder<>();
                    lite.<String, Integer>map("m").addEntryListener(EVEN, even, true);
                    map.put("k", 0);
                    sim.await("first event", () -> even.size() == 1, Duration.ofSeconds(5));
                    sim.partition(List.of(lite), List.of(data)); // well under SWIM's detection
                    int selected = 10_500;
                    for (int i = 1; i <= selected; i++) {
                        map.put("k", 2 * i);
                        map.put("other", 2 * i + 1);
                    }
                    sim.runFor(Duration.ofMillis(500));
                    sim.heal();
                    sim.await(
                            "last event",
                            () -> even.events().getLast().newValue() == 2 * selected,
                            Duration.ofSeconds(30));
                    long lost =
                            even.lost().stream().mapToLong(EventsLost::count).sum();
                    assertTrue(lost > 0, "the queue dropped events");
                    assertEquals(selected + 1, even.size() + lost);
                });
    }

    @Test
    void aPredicateThatFailsNeitherStopsTheWriteNorHidesTheChange() {
        Seeds.runOne(17, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> map = c.lite().map("m");
            Recorder<String, Integer> recorder = new Recorder<>();
            map.addEntryListener((key, value) -> 10 / value > 0, recorder, true);
            map.put("k", 1);
            map.put("k", 0); // the predicate divides by zero
            assertEquals(0, map.get("k"));
            map.put("j", 2);
            sim.await("events", () -> recorder.size() == 2 && !recorder.lost().isEmpty(), Duration.ofSeconds(10));
            assertEquals(List.of(new EventsLost("m", map.partitionOf("k"), 1)), recorder.lost());
        });
    }

    /** A predicate the members cannot read while {@link #UNREADABLE} is set, as when its class is missing. */
    private record Fragile() implements EntryPredicate<String, Integer> {
        static final AtomicBoolean UNREADABLE = new AtomicBoolean();

        @Override
        public boolean test(String key, Integer value) {
            return true;
        }

        private Object readResolve() throws java.io.ObjectStreamException {
            if (UNREADABLE.get()) throw new java.io.InvalidObjectException("no such class here");
            return this;
        }
    }

    @Test
    void aPredicateAMemberCannotRunIsRefusedOrItsChangesReportedLost() {
        Seeds.runOne(18, withLite(c -> c), sim -> {
            Cluster c = cluster(sim);
            LegioMap<String, Integer> map = c.lite().map("m");
            Recorder<String, Integer> refused = new Recorder<>();
            Fragile.UNREADABLE.set(true);
            try {
                LegioException error =
                        assertThrows(LegioException.class, () -> map.addEntryListener(new Fragile(), refused, true));
                assertTrue(error.getMessage().contains("no such class here"), error.getMessage());
                assertEquals(0, map.stats().listeners());

                Fragile.UNREADABLE.set(false);
                Recorder<String, Integer> recorder = new Recorder<>();
                map.addEntryListener(new Fragile(), recorder, true);
                Fragile.UNREADABLE.set(true);
                SimNode joiner = sim.start();
                sim.awaitMembers(5, joiner, c.lite());
                SimulatedClusterTest.awaitRedundancy(sim, c.lite(), Redundancy.SAFE);
                String there = keyOwnedBy(joiner);
                map.put(there, 1);
                sim.await("the loss", () -> !recorder.lost().isEmpty(), Duration.ofSeconds(10));
                assertEquals(List.of(new EventsLost("m", map.partitionOf(there), 1)), recorder.lost());
                assertEquals(0, refused.size() + refused.lost().size());
            } finally {
                Fragile.UNREADABLE.set(false);
            }
        });
    }

    @Test
    void anEncryptedMapFollowsAKeyAndRefusesAPredicate() {
        Random random = new Random(90);
        byte[] key = new byte[KeyProvider.KEY_BYTES];
        byte[] hmac = new byte[KeyProvider.KEY_BYTES];
        random.nextBytes(key);
        random.nextBytes(hmac);
        KeyProvider keys =
                KeyProvider.builder().key("k1", key).current("k1").hmacKey(hmac).build();
        Seeds.runOne(
                19,
                withLite(c -> c.keyProvider(keys)
                        .map("m", MapConfig.builder().encrypted(true).build())),
                sim -> {
                    Cluster c = cluster(sim);
                    LegioMap<String, Integer> map = c.lite().map("m");
                    Recorder<String, Integer> recorder = new Recorder<>();
                    map.addEntryListener("k", recorder, false);
                    for (int i = 0; i < 20; i++) map.put("other-" + i, i);
                    map.put("k", 1);
                    map.remove("k");
                    sim.await("events", () -> recorder.size() == 2, Duration.ofSeconds(10));
                    assertEquals(
                            List.of(event(Type.ADDED, "k", null, null), event(Type.REMOVED, "k", null, null)),
                            recorder.events());
                    LegioException refusal =
                            assertThrows(LegioException.class, () -> map.addEntryListener(EVEN, recorder, true));
                    assertTrue(refusal.getMessage().contains("encrypted"), refusal.getMessage());
                });
    }

    @Test
    void nothingSelectedIsMissedSilentlyThroughACrash() {
        Seeds.check(sim -> follow(sim, false));
    }

    @Test
    void nothingIsLostWhileMembersJoinAndLeaveGracefully() {
        Seeds.check(sim -> follow(sim, true));
    }

    /**
     * Two members update their own keys with increasing values while a member crashes, or one joins and
     * one leaves, at an instant drawn from the seed. The listeners, one of a key and one of a predicate,
     * see increasing values for each key; every acknowledged value selected is seen, or its partition
     * reported a loss; and what the predicate listener last heard of each key is what the map holds.
     */
    private static void follow(Simulation sim, boolean graceful) {
        List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start(), sim.start()));
        sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        SimNode listening = nodes.getFirst();
        EntryPredicate<String, Integer> third = (key, value) -> value % 3 != 0;
        LegioMap<String, Integer> followed = listening.map("m");
        Recorder<String, Integer> matching = new Recorder<>();
        followed.addEntryListener(third, matching, true);
        Map<String, Recorder<String, Integer>> ofKeys = new HashMap<>();
        Map<String, List<Integer>> acknowledged = new HashMap<>();
        AtomicInteger done = new AtomicInteger();
        for (int w = 0; w < 2; w++) {
            String prefix = "w" + w + "-";
            for (int k = 0; k < 10; k++) {
                acknowledged.put(prefix + k, new ArrayList<>());
                Recorder<String, Integer> recorder = new Recorder<>();
                followed.addEntryListener(prefix + k, recorder, true);
                ofKeys.put(prefix + k, recorder);
            }
        }
        for (int w = 0; w < 2; w++) {
            String prefix = "w" + w + "-";
            LegioMap<String, Integer> map = nodes.get(w).map("m");
            nodes.get(w).run("writes", () -> {
                for (int i = 1; i <= 60; i++) {
                    String key = prefix + i % 10;
                    try {
                        map.put(key, i);
                        synchronized (acknowledged) {
                            acknowledged.get(key).add(i);
                        }
                    } catch (RuntimeException e) {
                        // no primary in time: not acknowledged
                    }
                }
                done.incrementAndGet();
            });
        }
        sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 9000) * 1000L));
        List<SimNode> alive;
        if (graceful) {
            SimNode joiner = sim.start();
            nodes.getLast().shutdown();
            alive = List.of(nodes.get(0), nodes.get(1), nodes.get(2), joiner);
        } else {
            nodes.getLast().crash();
            alive = nodes.subList(0, 3);
        }
        sim.await("writers done", () -> done.get() == 2, Duration.ofMinutes(2));
        sim.awaitMembers(alive.size(), alive.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, listening, Redundancy.SAFE);
        sim.runFor(Duration.ofSeconds(20));

        for (var e : acknowledged.entrySet()) {
            String key = e.getKey();
            Integer held = followed.get(key);
            check(
                    followed,
                    matching,
                    key,
                    e.getValue().stream().filter(v -> v % 3 != 0).toList(),
                    held == null || held % 3 == 0 ? null : held);
            check(followed, ofKeys.get(key), key, e.getValue(), held);
            assertTrue(ofKeys.get(key).events().stream()
                    .allMatch(event -> event.key().equals(key)));
        }
        if (graceful) {
            assertEquals(List.of(), matching.lost(), "no loss when members join and leave gracefully");
            ofKeys.values().forEach(recorder -> assertEquals(List.of(), recorder.lost()));
        }
    }

    private static void check(
            LegioMap<String, Integer> map,
            Recorder<String, Integer> recorder,
            String key,
            List<Integer> selected,
            Integer held) {
        Set<Integer> seen = new HashSet<>();
        int highest = 0;
        Integer last = null;
        for (EntryEvent<String, Integer> e : recorder.events()) {
            if (!e.key().equals(key)) continue;
            last = e.newValue();
            if (last == null) continue;
            assertTrue(last >= highest, key + ": " + e + " after " + highest);
            highest = last;
            seen.add(last);
        }
        int partition = map.partitionOf(key);
        if (recorder.lost().stream().anyMatch(l -> l.partition() == partition)) return;
        for (int value : selected) {
            assertTrue(seen.contains(value), key + "=" + value + " acknowledged, neither seen nor reported lost");
        }
        assertEquals(held, last, key + ": what the listener last heard");
    }

    private static String keyOwnedBy(SimNode node) {
        for (int i = 0; ; i++) {
            String key = "key-" + i;
            if (node.node().partitions().isPrimary(node.map("m").partitionOf(key))) return key;
        }
    }

    /** Other keys of the same partition: their changes are numbered with the key's in the map's stream. */
    private static List<String> neighbours(SimNode node, String key, int count) {
        LegioMap<String, Integer> map = node.map("m");
        List<String> keys = new ArrayList<>();
        for (int i = 0; keys.size() < count; i++) {
            if (map.partitionOf("near-" + i) == map.partitionOf(key)) keys.add("near-" + i);
        }
        return keys;
    }
}
