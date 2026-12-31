package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.NearCacheConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.sim.SimulatedEntryListenerTest.Recorder;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * A listener outlives every copy of the map: the member that serves it next numbers its changes from
 * the start, below the places the listener has seen. The listener is told that it lost events, then
 * receives the changes again.
 */
class EntryListenerAfterLossSimulationTest {

    /** Type of the message that registers a subscription. */
    private static final short SUBSCRIBE = 90;

    /** Type of the message that acknowledges events. */
    private static final short EVENTS_ACK = 93;

    private static final int PARTITIONS = 8;
    private static final Duration SOON = Duration.ofSeconds(30);

    /** Every kind of listener of a member that holds no data, by name. */
    private static Map<String, Recorder<Integer, Integer>> listen(SimNode lite) {
        LegioMap<Integer, Integer> map = lite.map("m");
        Map<String, Recorder<Integer, Integer>> recorders = new LinkedHashMap<>();
        for (String name : List.of("whole map", "one key", "predicate")) recorders.put(name, new Recorder<>());
        map.addEntryListener(recorders.get("whole map"), true);
        map.addEntryListener(0, recorders.get("one key"), true);
        map.addEntryListener((key, value) -> value >= 0, recorders.get("predicate"), true);
        return recorders;
    }

    private static int written(Recorder<Integer, Integer> recorder, int value) {
        return (int) recorder.events().stream()
                .filter(e -> e.key() == 0 && Integer.valueOf(value).equals(e.newValue()))
                .count();
    }

    /**
     * Writes the key 0 under a new primary that knows nothing of the earlier ones: the first changes are
     * delivered or reported lost, the later ones delivered, once each.
     */
    private static void assertHears(Simulation sim, SimNode writer, Map<String, Recorder<Integer, Integer>> listeners) {
        LegioMap<Integer, Integer> map = writer.map("m");
        int partition = map.partitionOf(0);
        for (int i = 1000; i < 1003; i++) map.put(0, i);
        sim.runFor(SOON);
        for (int i = 2000; i < 2003; i++) map.put(0, i);
        sim.runFor(SOON);
        listeners.forEach((name, recorder) -> {
            boolean reported = recorder.lost().stream().anyMatch(l -> l.partition() == partition);
            for (int i = 1000; i < 1003; i++) {
                assertTrue(
                        reported || written(recorder, i) == 1,
                        name + ": the change to " + i + " was neither delivered nor reported lost");
            }
            assertTrue(reported, name + ": what the lost copies made of the map is unknown");
            for (int i = 2000; i < 2003; i++) {
                assertEquals(1, written(recorder, i), name + ": deliveries of the change to " + i);
            }
        });
    }

    /** The only data member made 20 changes, the one that takes over none: same epoch, lower numbers. */
    @Test
    void aNewPrimaryOfTheSameEpochIsHeard() {
        Seeds.check(b -> b.nodes(c -> c.partitionCount(PARTITIONS)).node("node-2", c -> c.liteMember(true)), sim -> {
            SimNode data = sim.start();
            SimNode lite = sim.start();
            sim.awaitMembers(2, data, lite);
            var listeners = listen(lite);
            LegioMap<Integer, Integer> map = data.map("m");
            for (int i = 0; i < 20; i++) map.put(0, i);
            sim.await("the first changes", () -> listeners.values().stream().allMatch(r -> r.size() == 20), SOON);
            listeners.forEach((name, r) -> assertEquals(List.of(), r.lost(), name));

            data.crash();
            SimNode anew = sim.start();
            sim.awaitMembers(2, anew, lite);
            assertHears(sim, anew, listeners);
        });
    }

    /** The new primary made as many changes before it knew the listeners: its place is the one they stand at. */
    @Test
    void changesMadeUpToTheSamePlaceAreReportedLost() {
        Seeds.check(b -> b.nodes(c -> c.partitionCount(PARTITIONS)).node("node-2", c -> c.liteMember(true)), sim -> {
            SimNode data = sim.start();
            SimNode lite = sim.start();
            sim.awaitMembers(2, data, lite);
            Recorder<Integer, Integer> recorder = new Recorder<>();
            lite.<Integer, Integer>map("m").addEntryListener(recorder, true);
            for (int i = 0; i < 20; i++) data.<Integer, Integer>map("m").put(0, i);
            sim.await("the first changes", () -> recorder.size() == 20, SOON);

            data.crash();
            sim.network().dropRequests((from, bytes) -> ByteBuffer.wrap(bytes).getShort() == SUBSCRIBE);
            SimNode anew = sim.start();
            sim.awaitMembers(2, anew, lite);
            LegioMap<Integer, Integer> map = anew.map("m");
            for (int i = 1000; i < 1020; i++) map.put(0, i);
            assertEquals(20, recorder.size(), "the new primary does not know the listener yet");
            sim.network().dropRequests((from, bytes) -> false);
            sim.runFor(SOON);
            assertTrue(recorder.lost().stream().anyMatch(l -> l.partition() == map.partitionOf(0)));
            map.put(0, 2000);
            sim.await("the next change", () -> written(recorder, 2000) == 1, SOON);
        });
    }

    /** The partitions changed hands before every data member was lost: the epochs start again below. */
    @Test
    void aNewPrimaryOfAnEarlierEpochIsHeard() {
        Seeds.check(b -> b.nodes(c -> c.partitionCount(PARTITIONS)).node("node-2", c -> c.liteMember(true)), sim -> {
            SimNode first = sim.start();
            SimNode lite = sim.start();
            sim.awaitMembers(2, first, lite);
            var listeners = listen(lite);
            first.<Integer, Integer>map("m").put(0, 0);
            SimNode second = sim.start();
            SimNode third = sim.start();
            sim.awaitMembers(4, first, second, third, lite);
            SimulatedClusterTest.awaitRedundancy(sim, first, Redundancy.SAFE);
            first.shutdown();
            sim.awaitMembers(3, second, third, lite);
            SimulatedClusterTest.awaitRedundancy(sim, second, Redundancy.SAFE);
            second.<Integer, Integer>map("m").put(0, 1);
            sim.await("the first changes", () -> listeners.values().stream().allMatch(r -> written(r, 1) == 1), SOON);
            int losses =
                    listeners.values().stream().mapToInt(r -> r.lost().size()).sum();
            assertEquals(0, losses, "nothing was lost so far");

            second.crash();
            third.crash();
            SimNode anew = sim.start();
            sim.awaitMembers(2, anew, lite);
            assertFalse(anew.map("m").containsKey(0), "every copy was lost");
            assertHears(sim, anew, listeners);
        });
    }

    /**
     * Without backups, members crash and others take their place, one after the other or together with a
     * network split: whatever the epochs and numbers of the primaries that follow, the listeners hear each
     * partition once the cluster is quiet, and know of each last change made before.
     */
    @Test
    void noPartitionStaysUnheardAfterRandomLosses() {
        Seeds.check(
                b -> b.nodes(c -> c.partitionCount(PARTITIONS).backupCount(0)).node("node-1", c -> c.liteMember(true)),
                sim -> {
                    Random random = new Random(sim.seed());
                    SimNode lite = sim.start();
                    List<SimNode> data = new ArrayList<>(List.of(sim.start(), sim.start()));
                    awaitAll(sim, lite, data);
                    LegioMap<Integer, Integer> map = lite.map("m");
                    Recorder<Integer, Integer> all = new Recorder<>();
                    Recorder<Integer, Integer> matching = new Recorder<>();
                    map.addEntryListener(all, true);
                    map.addEntryListener((key, value) -> value >= 0, matching, true);
                    int value = 0;
                    for (int round = 0; round < 6; round++) {
                        for (int i = random.nextInt(120); i > 0; i--) map.put(random.nextInt(40), value++);
                        if (random.nextInt(3) == 0) {
                            List<SimNode> away = List.of(data.removeFirst());
                            List<SimNode> here = new ArrayList<>(data);
                            here.add(lite);
                            sim.partition(here, away);
                            sim.runFor(Duration.ofSeconds(random.nextInt(20)));
                            sim.heal();
                            data.addAll(away);
                        } else {
                            for (int i = 1 + random.nextInt(data.size()); i > 0; i--) {
                                data.remove(random.nextInt(data.size())).crash();
                            }
                            while (data.size() < 2) data.add(sim.start());
                        }
                        sim.runFor(Duration.ofMillis(random.nextInt(8000)));
                        awaitAll(sim, lite, data);
                    }
                    sim.runFor(SOON);
                    int from = value;
                    for (int i = 0; i < 3; i++) {
                        for (int key = 0; key < 40; key++) map.put(key, value++);
                    }
                    sim.runFor(SOON);
                    for (var recorder : List.of(all, matching)) {
                        List<Integer> heard = recorder.events().stream()
                                .map(e -> e.newValue())
                                .filter(v -> v != null && v >= from)
                                .sorted()
                                .toList();
                        assertEquals(
                                IntStream.range(from, from + 3 * 40).boxed().toList(), heard);
                    }
                });
    }

    private static void awaitAll(Simulation sim, SimNode lite, List<SimNode> data) {
        List<SimNode> nodes = new ArrayList<>(data);
        nodes.add(lite);
        sim.awaitMembers(nodes.size(), nodes.toArray(SimNode[]::new));
    }

    /** Nothing is written after the loss: the listener is told all the same, whenever it learns who left. */
    @Test
    void aLossIsReportedWithoutWaitingForTheNextChange() {
        Seeds.check(
                b -> b.nodes(c -> c.partitionCount(PARTITIONS).backupCount(0)).node("node-3", c -> c.liteMember(true)),
                sim -> {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    SimNode lite = sim.start();
                    awaitAll(sim, lite, List.of(a, b));
                    Recorder<Integer, Integer> recorder = new Recorder<>();
                    LegioMap<Integer, Integer> map = lite.map("m");
                    map.addEntryListener(recorder, true);
                    for (int key = 0; key < 200; key++) map.put(key, key);
                    if (sim.seed() % 2 == 0) sim.await("the changes", () -> recorder.size() == 200, SOON);
                    Set<Integer> gone = new TreeSet<>();
                    for (int key = 0; key < 200; key++) {
                        if (a.node().partitions().isPrimary(map.partitionOf(key))) gone.add(map.partitionOf(key));
                    }
                    a.crash();
                    awaitAll(sim, lite, List.of(b));
                    sim.runFor(SOON);
                    Set<Integer> told = new TreeSet<>();
                    recorder.lost().forEach(l -> told.add(l.partition()));
                    assertEquals(gone, told);
                });
    }

    /** What an earlier primary sends again after the next one was heard does not take the stream back to it. */
    @Test
    void itemsSentAgainByAnEarlierPrimaryAreNotTakenForANewOne() {
        Seeds.check(b -> b.nodes(c -> c.partitionCount(PARTITIONS)).node("node-2", c -> c.liteMember(true)), sim -> {
            SimNode first = sim.start();
            SimNode lite = sim.start();
            sim.awaitMembers(2, first, lite);
            Recorder<Integer, Integer> recorder = new Recorder<>();
            LegioMap<Integer, Integer> map = lite.map("m");
            map.addEntryListener(recorder, true);
            AtomicBoolean unacknowledged = new AtomicBoolean(true);
            sim.network()
                    .dropAnswers(bytes ->
                            unacknowledged.get() && ByteBuffer.wrap(bytes).getShort() == EVENTS_ACK);
            for (int key = 0; key < 40; key++) map.put(key, key);
            SimNode second = sim.start();
            awaitAll(sim, lite, List.of(first, second));
            SimulatedClusterTest.awaitRedundancy(sim, first, Redundancy.SAFE);
            for (int key = 0; key < 40; key++) map.put(key, 100 + key);
            sim.runFor(Duration.ofSeconds(3));
            unacknowledged.set(false);
            sim.runFor(SOON);
            // Changes the first primary could not send in time are counted; -1 would be a step back.
            assertEquals(
                    List.of(),
                    recorder.lost().stream().filter(l -> l.count() < 0).toList());
            List<Integer> heard =
                    recorder.events().stream().map(e -> e.newValue()).toList();
            assertEquals(heard.stream().distinct().toList(), heard);
        });
    }

    /** A near cache drops what it read of the lost copies, and hears the changes of the new primary. */
    @Test
    void aNearCacheHearsTheNewPrimary() {
        NearCacheConfig near =
                NearCacheConfig.builder().timeToLive(Duration.ZERO).build();
        Seeds.check(
                b -> b.nodes(c -> c.partitionCount(PARTITIONS)
                                .map("m", MapConfig.builder().nearCache(near).build()))
                        .node("node-2", c -> c.liteMember(true)),
                sim -> {
                    SimNode data = sim.start();
                    SimNode lite = sim.start();
                    sim.awaitMembers(2, data, lite);
                    LegioMap<Integer, Integer> read = lite.map("m");
                    read.get(0);
                    for (int i = 0; i < 20; i++) data.<Integer, Integer>map("m").put(0, i);
                    sim.await("the last change", () -> Integer.valueOf(19).equals(read.get(0)), SOON);
                    data.crash();
                    SimNode anew = sim.start();
                    sim.awaitMembers(2, anew, lite);
                    LegioMap<Integer, Integer> map = anew.map("m");
                    for (int i = 100; i < 106; i++) {
                        map.put(0, i);
                        int now = i;
                        sim.await(
                                "the change to " + i, () -> Integer.valueOf(now).equals(read.get(0)), SOON);
                    }
                });
    }
}
