package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Graceful leaves keep every acknowledged write, also when the leaving node holds the only copy of
 * its partitions: two members leave one after the other while a third writes, and every write
 * acknowledged before, during or after the departures reads back from the members that stay.
 */
class GracefulLeaveSimulationTest {

    private static final int INITIAL_KEYS = 300;

    @Test
    void successiveLeavesWithoutBackupLoseNothing() {
        Seeds.check(setup -> setup.nodes(c -> c.backupCount(0)), GracefulLeaveSimulationTest::leaveWhileWriting);
    }

    @Test
    void successiveLeavesWithOneBackupLoseNothing() {
        Seeds.check(setup -> setup.nodes(c -> c.backupCount(1)), GracefulLeaveSimulationTest::leaveWhileWriting);
    }

    private static void leaveWhileWriting(Simulation sim) {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        SimNode d = sim.start();
        sim.awaitMembers(4, a, b, c, d);
        LegioMap<String, Integer> map = d.map("m");
        for (int k = 0; k < INITIAL_KEYS; k++) {
            map.put("k" + k, k);
        }
        sim.runFor(Duration.ofSeconds(2));

        Map<String, Integer> acked = new HashMap<>();
        boolean[] stop = {false};
        boolean[] done = {false};
        d.run("writer", () -> {
            try {
                for (int i = 0; !stop[0]; i++) {
                    String key = "w" + i;
                    try {
                        map.put(key, i);
                        acked.put(key, i);
                    } catch (RuntimeException unknownOutcome) {
                        acked.remove(key); // the write may or may not have happened: not checked
                    }
                }
            } finally {
                done[0] = true;
            }
        });
        sim.runFor(Duration.ofMillis(200));
        a.shutdown();
        sim.runFor(Duration.ofSeconds(1));
        b.shutdown();
        sim.runFor(Duration.ofSeconds(1));
        stop[0] = true;
        sim.await("writer stops", () -> done[0], Duration.ofSeconds(60));
        sim.awaitMembers(2, c, d);
        sim.runFor(Duration.ofSeconds(10)); // the last hand-offs settle

        List<String> lost = new ArrayList<>();
        LegioMap<String, Integer> onC = c.map("m");
        for (int k = 0; k < INITIAL_KEYS; k++) {
            Integer now = onC.get("k" + k);
            if (now == null || now != k) lost.add("k" + k + "=" + now);
        }
        int initialLost = lost.size();
        acked.forEach((key, value) -> {
            Integer now = onC.get(key);
            if (!value.equals(now)) lost.add(key + " acked " + value + " reads " + now);
        });
        assertTrue(acked.size() > 0, "the writer acknowledged no write");
        assertEquals(
                List.of(),
                lost.subList(0, Math.min(lost.size(), 10)),
                lost.size() + " acknowledged write(s) lost (" + initialLost + " of the " + INITIAL_KEYS
                        + " initial keys, " + (lost.size() - initialLost) + " of the " + acked.size()
                        + " written during the leaves)");
    }
}
