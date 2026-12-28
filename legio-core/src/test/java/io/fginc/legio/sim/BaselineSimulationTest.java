package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.Redundancy;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class BaselineSimulationTest {
    @Test
    void restartThenExpire() {
        Seeds.check(b -> b.nodes(c -> c.baselineDelay(Duration.ofSeconds(15))), sim -> {
            var a = sim.start();
            var b = sim.start();
            var c = sim.start();
            sim.awaitMembers(3, a, b, c);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            var before = a.info().partitions();
            c.crash();
            sim.awaitMembers(2, a, b);
            assertEquals(List.of(c.member().uuid()), a.info().reservedMembers());
            for (var p : before)
                assertEquals(
                        p.replicas().stream().filter(m -> !m.equals(c.member())).toList(),
                        a.info().partitions().get(p.id()).replicas());
            a.map("data").put("k", "during");
            var again = sim.start(c.host());
            sim.awaitMembers(3, a, b, again);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            assertEquals("during", again.map("data").get("k"));
            for (var p : before)
                assertEquals(p.replicas(), a.info().partitions().get(p.id()).replicas());
            again.crash();
            sim.awaitMembers(2, a, b);
            sim.runFor(Duration.ofSeconds(16));
            assertEquals(List.of(), a.info().reservedMembers());
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
        });
    }
}
