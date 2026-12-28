package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;

class TopologyTest {

    @Test
    void theEnvironmentDeclaresEachLevel() {
        LegioConfig config = LegioConfig.builder()
                .environment(Map.of("LEGIO_ZONE", "eu-west-1a", "LEGIO_HOST", " node-7 "))
                .build();
        assertEquals(new Topology("eu-west-1a", "", "node-7"), config.topology());
        assertEquals(
                new Topology("z", "r", ""),
                LegioConfig.builder()
                        .environment(Map.of("LEGIO_ZONE", "z", "LEGIO_RACK", "r"))
                        .build()
                        .topology());
        assertEquals(Topology.NONE, LegioConfig.builder().build().topology());
    }

    @Test
    void namesAreCheckedAndPrinted() {
        assertFalse(Topology.NONE.declared());
        assertTrue(Topology.of("z", "").declared());
        assertEquals("z/-/h", Topology.of("z", "h").toString());
        assertEquals("-", Topology.NONE.toString());
        assertThrows(IllegalArgumentException.class, () -> Topology.of("z\u001Fx", "h"));
        assertThrows(IllegalArgumentException.class, () -> Topology.of(" z", "h"));
        assertThrows(IllegalArgumentException.class, () -> Topology.of("z", "h".repeat(254)));
    }
}
