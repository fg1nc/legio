package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.compute.protocol.ComputeScheduling;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ComputePolicyTest {
    @Test
    void submittingMembersShareOneLimitPerApplication() {
        var env = ServerCommandLine.parse(List.of("--compute-policy=2;closing:2:3:a,b;simulation:-1:4:c"), Map.of())
                .environment();
        var policy = ComputePolicy.parse(env.get("LEGIO_COMPUTE_POLICY"));
        assertEquals(2, policy.grantsPerBoost());
        assertEquals(Map.of("a", "closing", "b", "closing", "c", "simulation"), policy.callers());
        assertEquals(
                Map.of("closing", new ComputeScheduling.Limit(2, 3), "simulation", new ComputeScheduling.Limit(-1, 4)),
                policy.applications());
    }

    @Test
    void refusesInvalidOrAmbiguousAssignments() {
        for (String value : new String[] {
            "1",
            "1;a:1:2",
            "0;a:1:1:x",
            "2;a:1:0:x",
            "2;a:1:2:x,",
            "2;a:x:1:y",
            "2;a:1:2:x;a:0:3:y",
            "2;a:1:2:x;b:0:3:x"
        }) {
            var failure = assertThrows(IllegalArgumentException.class, () -> ComputePolicy.parse(value), value);
            assertTrue(failure.getMessage().contains("LEGIO_COMPUTE_POLICY"));
        }
    }
}
