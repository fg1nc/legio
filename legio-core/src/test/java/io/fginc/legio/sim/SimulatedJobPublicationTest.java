package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.JobResultExpiredException;
import io.fginc.legio.api.LegioException;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class SimulatedJobPublicationTest {
    private static final Duration LIMIT = Duration.ofSeconds(30);

    @Test
    void overnightRetentionDropsBytesButKeepsTheReceiptAndRightsUntilRemoval() {
        SimWallClock wall = new SimWallClock();
        Seeds.check(builder -> builder.nodes(n -> n.clock(wall)), sim -> {
            wall.base = sim.scheduler().clock();
            wall.offset = 0;
            SimNode sender = sim.start(), reader = sim.start(), third = sim.start();
            sim.awaitMembers(3, sender, reader, third);
            var night = Duration.ofHours(16);
            var definition = JobDefinition.of(ctx -> new byte[8192])
                    .retainResultFor(night)
                    .readableBy(reader.member().uuid());
            sender.jobs().submitDetached("report", definition);
            sender.jobs()
                    .submitDetached(
                            "failed",
                            JobDefinition.of(ctx -> {
                                        throw new IllegalStateException("no input");
                                    })
                                    .retainResultFor(night));
            sim.await("published", () -> reader.jobs().status("report").state() == State.SUCCEEDED, LIMIT);
            sim.await("failed", () -> sender.jobs().status("failed").state() == State.FAILED, LIMIT);
            int before = storedBytes(sender);
            wall.offset = Duration.ofHours(15).toMillis();
            assertEquals(8192, ((byte[]) reader.jobs().result("report")).length);
            assertThrows(SecurityException.class, () -> third.jobs().result("report"));
            wall.offset = Duration.ofHours(17).toMillis();
            assertThrows(JobResultExpiredException.class, () -> reader.jobs().result("report"));
            assertEquals(State.EXPIRED, reader.jobs().status("report").state());
            assertEquals(
                    State.EXPIRED,
                    reader.jobs().registrations().getFirst().status().state());
            assertThrows(SecurityException.class, () -> third.jobs().result("report"));
            assertEquals(State.FAILED, sender.jobs().status("failed").state());
            assertTrue(assertThrows(LegioException.class, () -> sender.jobs().result("failed"))
                    .getMessage()
                    .contains("no input"));
            sim.await("expired payload physically removed", () -> before - storedBytes(sender) >= 8192, LIMIT);
            assertFalse(sender.jobs().submitDetached("report", definition).created());
            assertThrows(
                    JobRefusedException.class,
                    () -> sender.jobs().submitDetached("report", definition.retainResultFor(Duration.ofDays(1))));
            assertFalse(sender.jobs().cancel("report"));
            assertTrue(sender.jobs().remove("report"));
            assertNull(reader.jobs().status("report"));
            assertThrows(IllegalArgumentException.class, () -> reader.jobs().result("report"));
        });
    }

    private static int storedBytes(SimNode sender) {
        byte[] key = sender.node().serializer().toBytes("report");
        return sender.node()
                .maps()
                .readPrimary(null, io.fginc.legio.ClusterExecutor.SERVICE.controlPrefix() + "jobs", key)
                .value()
                .length;
    }
}
