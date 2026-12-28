package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.spi.Versioned;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Partition epochs travel with live copies. The persistent map journal holds the data versions. */
class PartitionEpochRestartSimulationTest {

    private static final String MAP = "orders";
    private static final String KEY = "shared";
    private static final long AHEAD = 1_000;

    @Test
    void restartingTheOnlyWitnessBeforeItSharesTheEpochIsEnoughToLoseIt() {
        withBackupAhead((sim, primary, backup) -> {
            stop(sim, backup);
            sim.awaitMembers(1, primary);
            SimNode back = sim.start(backup.host());
            ready(sim, primary, back);
            assertTrue(epoch(primary) < AHEAD);
            assertCopies(primary, back, "original");
            assertEquals(
                    "original",
                    primary.map(MAP).withConsistency(Consistency.ALL).put(KEY, "new"));
            assertCopies(primary, back, "new");
        });
    }

    @Test
    void aHigherEpochSurvivesARollingRestartButNotAColdRestart() {
        withBackupAhead(PartitionEpochRestartSimulationTest::restart);
    }

    @FunctionalInterface
    private interface Scenario {
        void run(Simulation sim, SimNode primary, SimNode backup);
    }

    private static void withBackupAhead(Scenario scenario) {
        Seeds.check(
                b -> b.nodes(c -> c.partitionCount(1)
                        .backupCount(1)
                        .persistentMaps(MAP)
                        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)),
                sim -> {
                    SimNode first = sim.start(), second = sim.start();
                    ready(sim, first, second);
                    SimNode primary = first.node().partitions().isPrimary(0) ? first : second;
                    SimNode backup = primary == first ? second : first;
                    primary.map(MAP).withConsistency(Consistency.ALL).put(KEY, "original");

                    // As after competing claims, only the backup has heard about a newer epoch.
                    var replica = backup.node().partitions();
                    long initial = replica.epoch(0);
                    assertFalse(replica.acceptsFrom(0, -1));
                    assertFalse(replica.acceptsFrom(0, Long.MAX_VALUE));
                    assertEquals(initial, replica.epoch(0));
                    assertTrue(replica.acceptsFrom(0, AHEAD));
                    assertTrue(epoch(primary) < AHEAD);
                    assertEquals(AHEAD, epoch(backup));

                    scenario.run(sim, primary, backup);
                });
    }

    private static void restart(Simulation sim, SimNode primary, SimNode backup) {
        // The surviving copy takes over, serves a write and passes its epoch to the returning member.
        stop(sim, primary);
        sim.awaitMembers(1, backup);
        assertEquals("original", backup.map(MAP).put(KEY, "during restart"));
        assertTrue(epoch(backup) > AHEAD);
        SimNode back = sim.start(primary.host());
        ready(sim, back, backup);
        assertCopies(back, backup, "during restart");
        long partial = epoch(back);
        assertTrue(partial > AHEAD);

        // Replace the other process too. A live copy bridges the two generations.
        stop(sim, backup);
        sim.awaitMembers(1, back);
        SimNode other = sim.start(backup.host());
        ready(sim, back, other);
        assertEquals(
                "during restart", back.map(MAP).withConsistency(Consistency.ALL).put(KEY, "before stop"));
        assertCopies(back, other, "before stop");
        long rolling = epoch(other);
        assertTrue(rolling >= partial);
        Versioned saved = copy(back);

        // No live replica or in-flight exchange can now supply the previous epoch.
        for (SimNode member : List.of(back, other)) stop(sim, member);
        sim.runFor(Duration.ofSeconds(1));
        SimNode a = sim.start(back.host()), b = sim.start(other.host());
        ready(sim, a, b);
        assertTrue(epoch(a) > 0 && epoch(a) < AHEAD);
        assertCopies(a, b, "before stop");
        assertEquals(saved.timestamp(), copy(a).timestamp());
        assertEquals(saved.writer(), copy(a).writer());
        assertEquals("before stop", b.map(MAP).withConsistency(Consistency.ALL).put(KEY, "after stop"));
        assertCopies(a, b, "after stop");
    }

    private static void stop(Simulation sim, SimNode member) {
        member.crash();
        sim.powerLoss(member.host());
    }

    private static void ready(Simulation sim, SimNode a, SimNode b) {
        sim.awaitMembers(2, a, b);
        SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
        sim.await("matching epochs", () -> epoch(a) == epoch(b), Duration.ofSeconds(10));
    }

    private static long epoch(SimNode member) {
        return member.node().partitions().epoch(0);
    }

    private static Versioned copy(SimNode member) {
        return member.node().journal().get(0, MAP, member.node().serializer().toBytes(KEY));
    }

    private static void assertCopies(SimNode a, SimNode b, String value) {
        Versioned left = copy(a), right = copy(b);
        assertArrayEquals(a.node().serializer().toBytes(value), left.value());
        assertArrayEquals(left.value(), right.value());
        assertEquals(left.timestamp(), right.timestamp());
        assertEquals(left.writer(), right.writer());
    }
}
