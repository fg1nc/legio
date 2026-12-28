package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.Redundancy;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class RollingSimulationTest {
    @Test
    void waitForEveryCopyBeforeNextCrash() {
        Seeds.check(sim -> {
            var a = sim.start();
            var b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
            a.map("orders").put("k", "v");
            for (int i = 0; i < 2; i++) {
                b.crash();
                sim.awaitMembers(1, a);
                assertEquals(
                        Redundancy.AT_RISK,
                        sim.result(a.clusterInfo(), Duration.ofSeconds(10)).redundancy());
                var back = sim.start(b.host());
                sim.awaitMembers(2, a, back);
                SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                b = a;
                a = back;
                assertEquals("v", a.map("orders").get("k"));
            }
        });
    }
}
