package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import java.time.Duration;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** Members of two cluster protocols, which refuse each other when a connection opens. */
class OtherVersionSimulationTest {

    private static final byte EARLIER = 3;

    @Test
    void aMemberOfAnotherVersionDoesNotStartAndTheClusterKeepsItsData() {
        Seeds.check(sim -> {
            for (int i = 1; i <= 3; i++) sim.network().protocol("node-" + i, EARLIER);
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            fill(a, "before");

            // One member stops, and its replacement on the same host runs the other version.
            c.shutdown();
            sim.network().protocol(c.host(), io.fginc.legio.internal.net.ClusterProtocol.NUMBER);
            for (int attempt = 0; attempt < 3; attempt++) {
                var refused = assertThrows(LegioException.class, () -> sim.start(c.host()));
                assertTrue(refused.getMessage().contains("runs Legio 0.10.0"), refused.getMessage());
                sim.runFor(Duration.ofSeconds(20));
            }
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            assertAll(a, "before");
            assertAll(b, "before");

            // Back to the version of the others, it takes its place again.
            sim.network().protocol(c.host(), EARLIER);
            SimNode back = sim.start(c.host());
            sim.awaitMembers(3, a, b, back);
            assertAll(back, "before");
        });
    }

    @Test
    void twoVersionsThatMeetAfterACutStayApart() {
        Seeds.check(sim -> {
            sim.network().protocol("node-1", EARLIER);
            sim.network().protocol("node-2", EARLIER);
            sim.network().partition(List.of("node-1", "node-2"), List.of("node-3", "node-4"));
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            SimNode d = sim.start();
            sim.awaitMembers(2, a, b);
            sim.awaitMembers(2, c, d);
            fill(a, "old");
            fill(c, "new");
            a.map("only-old").put("k", 1);

            sim.heal();
            sim.runFor(Duration.ofMinutes(2));

            sim.awaitMembers(2, a, b, c, d);
            for (SimNode node : List.of(a, b)) assertAll(node, "old");
            for (SimNode node : List.of(c, d)) assertAll(node, "new");
            assertNull(d.map("only-old").get("k"));
        });
    }

    private static void fill(SimNode node, String value) {
        for (int i = 0; i < 50; i++) node.map("data").put("k" + i, value);
    }

    private static void assertAll(SimNode node, String value) {
        IntStream.range(0, 50).forEach(i -> assertEquals(value, node.map("data").get("k" + i), node + " k" + i));
    }
}
