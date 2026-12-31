package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Compute;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.UnsupportedCapabilityException;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.operations.DurableTasks;
import java.util.List;
import org.junit.jupiter.api.Test;

class DurableTaskPoolTest {
    @Test
    void selectCapableEndpointBeforeSubmittingAndNeverReissueAnUnansweredTake() throws Exception {
        try (var old = new ServerPoolTest.Node("Not found");
                var current = new ServerPoolTest.Node(ServiceWire.fields(true));
                var pool = Nuntius.connect(List.of(old.uri, current.uri), null);
                var single = Nuntius.connect(old.uri)) {
            current.capabilities = Capabilities.DURABLE_TASKS;
            var jobs = DurableTasks.on(pool);
            assertTrue(jobs.releaseResult("job"));
            assertTrue(old.calls.isEmpty());
            assertEquals(List.of("/portable/task/release"), current.calls);
            current.status = 504;
            assertThrows(UnknownOutcomeException.class, () -> jobs.takeResult("job"));
            assertEquals(List.of("/portable/task/release", "/portable/task/take"), current.calls);
            assertTrue(old.calls.isEmpty());
            current.ready = 503;
            old.status = 404;
            for (var client : List.of(single, pool)) {
                var tasks = DurableTasks.on(client);
                var refused = assertThrows(
                        UnsupportedCapabilityException.class,
                        () -> tasks.submitTask("job", new Compute.Task("app", "example.Work")));
                assertEquals(Capabilities.DURABLE_TASKS, refused.capability());
                assertThrows(UnsupportedCapabilityException.class, () -> tasks.takeResult("job"));
            }
            assertEquals(List.of("/portable/task/submit", "/portable/task/take"), old.calls);
        }
    }
}
