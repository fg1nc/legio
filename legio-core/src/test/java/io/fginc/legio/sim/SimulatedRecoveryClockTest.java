package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Versioned;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Concurrent writes to the same recovered key on opposite sides of a network split. */
class SimulatedRecoveryClockTest {

    private static final String MAP = "orders";
    private static final String KEY = "shared";
    private static final Duration MAX_DRIFT = Duration.ofMinutes(1);

    private Clock wall;

    @Test
    void afterASmallClockRollbackBothWritesSupersedeTheRecoveredVersion() {
        restartWithRollback(Duration.ofSeconds(30));
    }

    @Test
    void beyondMaxDriftBothWritesStillSupersedeTheRecoveredVersionWithoutAdvancingTheWholeClock() {
        restartWithRollback(Duration.ofSeconds(120));
    }

    private void restartWithRollback(Duration rollback) {
        Seeds.check(
                b -> b.nodes(node -> node.clock(wall)
                        .partitionCount(1)
                        .backupCount(1)
                        .antiEntropyInterval(Duration.ofSeconds(1))
                        .persistentMaps(MAP)
                        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
                        .maxClockDrift(MAX_DRIFT)),
                sim -> exercise(sim, rollback));
    }

    private void exercise(Simulation sim, Duration rollback) {
        wall = sim.scheduler().clock();
        SimNode first = sim.start(), second = sim.start();
        awaitCopies(sim, first, second);
        first.map(MAP).withConsistency(Consistency.ALL).put(KEY, "original");
        byte[] key = first.node().serializer().toBytes(KEY);
        Versioned original = copy(first, key);
        assertCopy(original, copy(second, key));
        for (SimNode member : List.of(first, second)) {
            member.crash();
            sim.powerLoss(member.host());
        }

        wall = new Simulation.SkewedClock(wall, rollback.negated());
        SimNode left = sim.start(first.host()), right = sim.start(second.host());
        awaitCopies(sim, left, right);
        for (SimNode member : List.of(left, right)) {
            assertCopy(original, copy(member, key));
            assertEquals(rollback.compareTo(MAX_DRIFT) <= 0, member.node().timestamp() > original.timestamp());
        }

        sim.partition(List.of(left), List.of(right));
        sim.awaitMembers(1, left, right);
        assertEquals("original", left.map(MAP).put(KEY, "left"));
        assertEquals("original", right.map(MAP).put(KEY, "right"));
        Versioned a = copy(left, key), b = copy(right, key);
        assertTrue(a.timestamp() > original.timestamp());
        assertTrue(b.timestamp() > original.timestamp());
        assertArrayEquals(left.node().serializer().toBytes("left"), a.value());
        assertArrayEquals(right.node().serializer().toBytes("right"), b.value());
        // Outside the drift limit the two primaries can select the same logical counter.
        boolean leftWins =
                a.timestamp() == b.timestamp() ? a.writer().compareTo(b.writer()) > 0 : a.timestamp() > b.timestamp();
        Versioned winner = leftWins ? a : b;

        sim.heal();
        awaitCopies(sim, left, right);
        // SAFE counts complete copies. Their concurrent changes can still need anti-entropy.
        sim.await(
                "both local journals hold the winning version",
                () -> matches(winner, copy(left, key)) && matches(winner, copy(right, key)),
                Duration.ofSeconds(30));
        for (SimNode member : List.of(left, right)) {
            assertCopy(winner, copy(member, key));
        }
        assertEquals(
                leftWins ? "left" : "right",
                left.map(MAP).withConsistency(Consistency.ALL).put(KEY, "final"));
        Versioned last = copy(left, key);
        assertTrue(last.timestamp() > winner.timestamp());
        assertCopy(last, copy(right, key));
    }

    private static boolean matches(Versioned winner, Versioned copy) {
        return copy != null
                && winner.timestamp() == copy.timestamp()
                && winner.writer().equals(copy.writer());
    }

    private static void awaitCopies(Simulation sim, SimNode first, SimNode second) {
        sim.awaitMembers(2, first, second);
        SimulatedClusterTest.awaitRedundancy(sim, first, Redundancy.SAFE);
    }

    private static Versioned copy(SimNode member, byte[] key) {
        return member.node().journal().get(0, MAP, key);
    }

    private static void assertCopy(Versioned expected, Versioned actual) {
        assertEquals(expected.timestamp(), actual.timestamp());
        assertEquals(expected.writer(), actual.writer());
        assertArrayEquals(expected.value(), actual.value());
    }
}
