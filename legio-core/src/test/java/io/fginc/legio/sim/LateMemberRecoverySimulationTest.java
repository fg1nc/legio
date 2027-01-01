package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.MapJournal;
import io.fginc.legio.spi.PersistenceProvider;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.UnaryOperator;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

/**
 * A stops first, B goes on and confirms writes, everything stops, A restarts alone and serves without B
 * ({@code persistenceRecoveryTimeout}). When B comes back, each write it confirmed is either served again or kept
 * on its disk, in a place that its logs name, and no removal confirmed meanwhile is undone.
 */
class LateMemberRecoverySimulationTest {

    private static final String MAP = "orders";
    private static final int ENTRIES = 40;
    private static final int PARTITIONS = 17;
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final Duration TTL = Duration.ofSeconds(20);
    private static final Duration PAST_TTL = Duration.ofSeconds(40);

    private static final UnaryOperator<Simulation.Builder> CLUSTER = b -> b.nodes(c -> c.persistentMaps(MAP)
            .backupCount(1)
            .partitionCount(PARTITIONS)
            .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
            .persistenceRecoveryTimeout(TIMEOUT)
            .tombstoneTtl(TTL));

    /** The clocks of the machines disagree by up to two seconds. */
    private static final UnaryOperator<Simulation.Builder> SKEWED =
            b -> CLUSTER.apply(b).clockSkew(Duration.ofSeconds(1));

    /** How the members stop, and how long B runs without A: less or more than a dead member stays in its baseline. */
    private record Stop(boolean graceful, Duration alone) {
        void stop(Simulation sim, SimNode node) {
            if (graceful) {
                node.shutdown();
            } else {
                crash(sim, node);
            }
        }
    }

    private static final List<Stop> STOPS = List.of(
            new Stop(true, Duration.ofSeconds(5)),
            new Stop(true, Duration.ofSeconds(90)),
            new Stop(false, Duration.ofSeconds(5)),
            new Stop(false, Duration.ofSeconds(90)));

    @Test
    void writesConfirmedByTheLastMemberAliveAreNeverDestroyedWhenItComesBackLate() {
        for (Stop stop : STOPS) {
            Seeds.check(CLUSTER, sim -> lastAliveComesBack(sim, stop, PAST_TTL, true));
        }
    }

    @Test
    void norWithClocksSlightlyApart() {
        for (Stop stop : STOPS) {
            Seeds.check(SKEWED, sim -> lastAliveComesBack(sim, stop, PAST_TTL, true));
        }
    }

    @Test
    void theLastMemberAliveGivesItsWritesBackWithinTheTombstoneTtl() {
        for (Stop stop : STOPS) {
            Seeds.check(SKEWED, sim -> lastAliveComesBack(sim, stop, Duration.ofSeconds(4), false));
        }
    }

    private static void lastAliveComesBack(Simulation sim, Stop stop, Duration servedWithoutB, boolean late) {
        try (var logs = new Logs()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            Map<String, Integer> confirmed = writeThenGoOnWithoutA(sim, stop, a, b);
            crash(sim, b);

            SimNode backA = serveAlone(sim, a);
            sim.runFor(servedWithoutB);
            SimNode backB = sim.start(b.host());
            sim.awaitMembers(2, backA, backB);
            settle(sim, backB);

            if (late) {
                assertKept(sim, logs, b.host(), confirmed);
            } else {
                assertEquals(List.of(), setAside(sim, b.host()));
                for (SimNode node : List.of(backA, backB)) {
                    confirmed.forEach((key, value) ->
                            assertEquals(value, node.map(MAP).get(key), key + " read from " + node.host()));
                }
            }
        }
    }

    /** A restarts once more before B comes back: it then publishes it was alive after B, whose writes it never saw. */
    @Test
    void norWhenTheMemberThatServesRestartedSince() {
        for (Stop stop : STOPS) {
            Seeds.check(SKEWED, sim -> {
                try (var logs = new Logs()) {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    Map<String, Integer> confirmed = writeThenGoOnWithoutA(sim, stop, a, b);
                    crash(sim, b);
                    SimNode alone = serveAlone(sim, a);
                    sim.runFor(Duration.ofSeconds(90));
                    crash(sim, alone);
                    SimNode again = serveAlone(sim, a);
                    SimNode backB = sim.start(b.host());
                    sim.awaitMembers(2, again, backB);
                    settle(sim, backB);
                    assertKept(sim, logs, b.host(), confirmed);
                }
            });
        }
    }

    /** Three members, two copies: A, then C stop before B; A and C restart without B. */
    @Test
    void norAmongThreeMembers() {
        for (Stop stop : STOPS) {
            Seeds.check(SKEWED, sim -> {
                try (var logs = new Logs()) {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    SimNode c = sim.start();
                    sim.awaitMembers(3, a, b, c);
                    SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                    stop.stop(sim, a);
                    sim.awaitMembers(2, b, c);
                    SimulatedClusterTest.awaitRedundancy(sim, b, Redundancy.SAFE);
                    Map<String, Integer> confirmed = writeThenGoOnWithoutA(sim, stop, c, b);
                    crash(sim, b);

                    SimNode backA = sim.start(a.host());
                    SimNode backC = sim.start(c.host());
                    sim.awaitMembers(2, backA, backC);
                    sim.await(
                            "both serve",
                            () -> backA.persistence().phase() == PersistenceInfo.Phase.SERVING
                                    && backC.persistence().phase() == PersistenceInfo.Phase.SERVING,
                            Duration.ofMinutes(1));
                    sim.runFor(PAST_TTL);
                    SimNode backB = sim.start(b.host());
                    sim.awaitMembers(3, backA, backB, backC);
                    settle(sim, backB);
                    assertKept(sim, logs, b.host(), confirmed);
                }
            });
        }
    }

    /** What A removed or wrote again while B was away stands; what B had confirmed is kept aside. */
    @Test
    void whatTheServingMemberRemovedOrWroteAgainStands() {
        for (Stop stop : STOPS) {
            Seeds.check(SKEWED, sim -> {
                try (var logs = new Logs()) {
                    SimNode a = sim.start();
                    SimNode b = sim.start();
                    Map<String, Integer> confirmed = writeThenGoOnWithoutA(sim, stop, a, b);
                    crash(sim, b);
                    SimNode backA = serveAlone(sim, a);
                    LegioMap<String, Integer> map = backA.map(MAP);
                    Map<String, Integer> expected = new TreeMap<>();
                    for (int i = 0; i < ENTRIES; i++) {
                        switch (i % 4) {
                            case 0 -> map.remove("k" + i);
                            case 1 -> {
                                map.remove("k" + i);
                                map.put("k" + i, 2);
                                expected.put("k" + i, 2);
                            }
                            case 2 -> {
                                map.put("k" + i, 3);
                                expected.put("k" + i, 3);
                            }
                            default -> expected.put("k" + i, 0);
                        }
                    }
                    sim.runFor(Duration.ofSeconds(60)); // the removal markers are purged
                    SimNode backB = sim.start(b.host());
                    sim.awaitMembers(2, backA, backB);
                    settle(sim, backB);
                    for (SimNode node : List.of(backA, backB)) {
                        assertEquals(expected, served(node), "read from " + node.host());
                    }
                    assertKept(sim, logs, b.host(), confirmed);
                }
            });
        }
    }

    /**
     * A member really behind the others, which never stopped: its copies are dropped as before, and nothing is
     * set aside, as each of its writes has a copy on a member that stayed.
     */
    @Test
    void aMemberBehindAClusterThatWentOnDropsItsCopies() {
        Seeds.check(SKEWED, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, Integer> map = a.map(MAP);
            for (int i = 0; i < ENTRIES; i++) {
                map.put("k" + i, i);
            }
            sim.runFor(Duration.ofSeconds(90));
            crash(sim, b);
            sim.runFor(Duration.ofSeconds(10));
            Map<String, Integer> expected = new TreeMap<>();
            for (int i = 0; i < ENTRIES; i++) {
                if (i % 2 == 0) {
                    map.remove("k" + i);
                } else {
                    expected.put("k" + i, i);
                }
            }
            sim.runFor(Duration.ofSeconds(60));
            SimNode back = sim.start(b.host());
            sim.awaitMembers(3, a, back, c);
            settle(sim, back);
            for (SimNode node : List.of(a, back, c)) {
                assertEquals(expected, served(node), "read from " + node.host());
            }
            assertEquals(List.of(), setAside(sim, b.host()));
        });
    }

    /** The two members that held both copies of some entries die, a third goes on, they come back late. */
    @Test
    void bothHoldersOfAnEntryComingBackLateDestroyNothing() {
        Seeds.check(SKEWED, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            LegioMap<String, Integer> map = a.map(MAP);
            Map<String, Integer> confirmed = new TreeMap<>();
            for (int i = 0; i < ENTRIES; i++) {
                map.put("k" + i, i);
                confirmed.put("k" + i, i);
            }
            sim.runFor(Duration.ofSeconds(90));
            crash(sim, b);
            crash(sim, c);
            sim.runFor(Duration.ofSeconds(60));
            SimNode backB = sim.start(b.host());
            SimNode backC = sim.start(c.host());
            sim.awaitMembers(3, a, backB, backC);
            settle(sim, backB);
            Map<String, Integer> found = served(a);
            for (String host : List.of(b.host(), c.host())) {
                setAside(sim, host).forEach(aside -> aside.entries().forEach(found::putIfAbsent));
            }
            assertEquals(confirmed, found, "served, or kept on the disk of a member that came back");
        });
    }

    /** The disk refuses to set the copies aside: the member does not start, and deletes nothing. */
    @Test
    void aDiskThatCannotSetTheCopiesAsideLosesNothing() {
        Seeds.check(CLUSTER, sim -> {
            try (var logs = new Logs()) {
                SimNode a = sim.start();
                SimNode b = sim.start();
                Map<String, Integer> confirmed = writeThenGoOnWithoutA(sim, STOPS.getFirst(), a, b);
                crash(sim, b);
                SimNode backA = serveAlone(sim, a);
                sim.runFor(PAST_TTL);

                sim.disk(b.host()).failAfter(0);
                var failure = assertThrows(LegioException.class, () -> sim.start(b.host()));
                assertTrue(failure.getMessage().contains("set-aside"), failure.getMessage());
                sim.runFor(Duration.ofSeconds(30));
                assertEquals(PersistenceInfo.Phase.SERVING, backA.persistence().phase());
                sim.powerLoss(b.host()); // the disk works again

                SimNode backB = sim.start(b.host());
                sim.awaitMembers(2, backA, backB);
                settle(sim, backB);
                assertKept(sim, logs, b.host(), confirmed);
            }
        });
    }

    // --- steps ----------------------------------------------------------------------------------

    /**
     * Both hold {@code k*} at 0; A stops; B confirms {@code k*} at 1 and new entries {@code n*}. Returns what it
     * confirmed.
     */
    private static Map<String, Integer> writeThenGoOnWithoutA(Simulation sim, Stop stop, SimNode a, SimNode b) {
        sim.awaitMembers(2, a, b);
        SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
        LegioMap<String, Integer> map = b.map(MAP);
        for (int i = 0; i < ENTRIES; i++) {
            map.put("k" + i, 0);
        }
        sim.runFor(Duration.ofSeconds(2));
        stop.stop(sim, a);
        sim.runFor(stop.alone());
        Map<String, Integer> confirmed = new TreeMap<>();
        for (int i = 0; i < ENTRIES; i++) {
            map.put("k" + i, 1);
            confirmed.put("k" + i, 1);
            map.put("n" + i, 1);
            confirmed.put("n" + i, 1);
        }
        sim.runFor(Duration.ofSeconds(2));
        return confirmed;
    }

    private static SimNode serveAlone(Simulation sim, SimNode stopped) {
        SimNode node = sim.start(stopped.host());
        sim.await(
                node.host() + " serves without the others",
                () -> node.persistence().phase() == PersistenceInfo.Phase.SERVING,
                Duration.ofMinutes(1));
        assertEquals(List.of(), node.persistence().lostPartitions());
        return node;
    }

    private static void settle(Simulation sim, SimNode node) {
        SimulatedClusterTest.awaitRedundancy(sim, node, Redundancy.SAFE);
        sim.runFor(Duration.ofSeconds(10));
        assertEquals(PersistenceInfo.Phase.SERVING, node.persistence().phase());
    }

    private static void crash(Simulation sim, SimNode node) {
        node.crash();
        sim.powerLoss(node.host());
    }

    private static Map<String, Integer> served(SimNode node) {
        LegioMap<String, Integer> map = node.map(MAP);
        Map<String, Integer> found = new TreeMap<>();
        for (String prefix : List.of("k", "n")) {
            for (int i = 0; i < ENTRIES; i++) {
                Integer value = map.get(prefix + i);
                if (value != null) {
                    found.put(prefix + i, value);
                }
            }
        }
        return found;
    }

    // --- what is set aside ----------------------------------------------------------------------

    private record Aside(Path directory, Map<String, Integer> entries) {}

    /** The journals of {@code host} set aside, read back as a member started on them would. */
    private static List<Aside> setAside(Simulation sim, String host) {
        List<Aside> found = new ArrayList<>();
        var serializer = DefaultSerializer.withDefaults();
        for (Path directory : sim.disk(host).list(Path.of(Simulation.MAPS_DIR, "set-aside"))) {
            try (MapJournal journal = PersistenceProvider.load()
                    .openJournal(
                            new InMemoryPartitionStore(PARTITIONS),
                            sim.disk(host),
                            new MapJournal.Settings(directory, MapJournal.Sync.ALWAYS, 1 << 20),
                            PARTITIONS,
                            MAP::equals,
                            Runnable::run,
                            sim.scheduler().clock()::millis)) {
                assertEquals(List.of(), journal.recover().damaged());
                Map<String, Integer> entries = new TreeMap<>();
                for (int p = 0; p < PARTITIONS; p++) {
                    journal.forEach(p, e -> {
                        if (e.value().value() != null) {
                            entries.put((String) serializer.fromBytes(e.key()), (Integer)
                                    serializer.fromBytes(e.value().value()));
                        }
                    });
                }
                assertTrue(journal.lastAlive() > 0, "a member started on it alone keeps the copies");
                found.add(new Aside(directory, entries));
            } catch (IOException e) {
                throw new AssertionError("Cannot read " + directory, e);
            }
        }
        return found;
    }

    private static void assertKept(Simulation sim, Logs logs, String host, Map<String, Integer> confirmed) {
        List<Aside> asides = setAside(sim, host);
        List<String> destroyed = confirmed.entrySet().stream()
                .filter(e -> asides.stream()
                        .noneMatch(a -> Objects.equals(a.entries().get(e.getKey()), e.getValue())))
                .map(Map.Entry::getKey)
                .toList();
        assertEquals(List.of(), destroyed, "confirmed writes destroyed on " + host + ", the only member that had them");
        for (Aside aside : asides) {
            assertTrue(
                    logs.errors.stream()
                            .anyMatch(m -> m.contains(aside.directory().toString())),
                    "an error names " + aside.directory() + ": " + logs.errors);
        }
    }

    /** The errors the members log. */
    private static final class Logs extends Handler implements AutoCloseable {
        private static final Logger LEGIO = Logger.getLogger("io.fginc.legio");
        final List<String> errors = new CopyOnWriteArrayList<>();

        Logs() {
            LEGIO.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getLevel() == Level.SEVERE) {
                errors.add(record.getMessage());
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            LEGIO.removeHandler(this);
        }
    }
}
