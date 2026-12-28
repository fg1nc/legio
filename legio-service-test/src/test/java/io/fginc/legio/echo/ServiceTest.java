package io.fginc.legio.echo;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.ServiceDirectory.Target;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(40)
class ServiceTest {
    private final String cluster = UUID.randomUUID().toString();
    private final int[] ports = TestPorts.free(2);

    private LegioConfig.Builder member(int i) {
        var builder = LegioConfig.builder()
                .clusterName(cluster)
                .multicast(false)
                .port(ports[i])
                .portAutoIncrement(false)
                .persistIdentity(false)
                .banner(false);
        if (i > 0) builder.seeds("127.0.0.1:" + ports[0]);
        return builder;
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("Did not converge");
            Thread.sleep(10);
        }
    }

    @Test
    void onlyEnabledMembersAdvertiseAndTheClientUsesNoProvider() throws Exception {
        try (var a = LegioNode.start(member(0).build());
                var b = LegioNode.start(
                        member(1).liteMember(true).service(Echo.ECHO).build())) {
            var directory = a.serviceDirectory();
            await(() -> !directory.targets(Echo.ECHO).isEmpty());
            var target = directory.targets(Echo.ECHO).getFirst();
            assertEquals(b.localMember().uuid(), target.uuid());
            assertEquals(List.of(target), directory.targets(Echo.ECHO));
            assertFalse(b.memberAttributes().containsKey("legio.services"));
            assertThrows(IllegalArgumentException.class, () -> a.setMemberAttribute("legio.services", "test.echo@1"));
            byte[] payload = {-1, 0, 3};
            assertArrayEquals(
                    payload, directory.request(target, "echo", payload).join());
            var other = new Capability("test.echo", 2);
            assertTrue(directory.targets(other).isEmpty());
            var mismatch = new Target(target.uuid(), target.generation(), other);
            var failure = assertThrows(
                    CompletionException.class,
                    () -> directory.request(mismatch, "echo", payload).join());
            assertInstanceOf(ServiceDirectory.Refused.class, failure.getCause());
            a.map("orders").put("A", "ok");
            assertEquals("ok", b.map("orders").get("A"));
        }
    }

    @Test
    void eachProcessHasItsOwnServiceEvenInOneJvm() throws Exception {
        try (var a = LegioNode.start(member(0).service(Echo.ECHO).build());
                var b = LegioNode.start(member(1).service(Echo.ECHO).build())) {
            var directory = a.serviceDirectory();
            await(() -> directory.targets(Echo.ECHO).size() == 2);
            assertTrue(directory.targets(Echo.ECHO).stream()
                    .anyMatch(t -> t.uuid().equals(b.localMember().uuid())));
            for (var target : directory.targets(Echo.ECHO)) {
                assertEquals(1, directory.request(target, "count", new byte[0]).join()[0]);
                assertEquals(2, directory.request(target, "count", new byte[0]).join()[0]);
            }
        }
    }

    @Test
    void absentOrFailedProviderDoesNotLeaveAnOpenPort() {
        var missing = new Capability("missing", 1);
        var absent = assertThrows(
                LegioException.class,
                () -> LegioNode.start(member(0).service(missing).build()));
        assertTrue(absent.getMessage().contains("missing"));
        var failed = assertThrows(
                LegioException.class,
                () -> LegioNode.start(member(0).service(FailedStart.FAIL).build()));
        assertTrue(failed.getMessage().contains("test.failure"));
        assertEquals(1, FailedStart.CLOSED.get());
        try (var node = LegioNode.start(member(0).build())) {
            assertTrue(node.serviceDirectory().targets(Echo.ECHO).isEmpty());
        }
    }

    @Test
    void leavingAnswersAnAdmittedCallBeforeClosingItsProvider() throws Exception {
        try (var a = LegioNode.start(member(0).build());
                var b = LegioNode.start(
                        member(1).liteMember(true).service(HeldCall.HOLD).build())) {
            var directory = a.serviceDirectory();
            await(() -> !directory.targets(HeldCall.HOLD).isEmpty());
            assertEquals(1, directory.targets(Echo.ECHO).size());
            var target = directory.targets(HeldCall.HOLD).getFirst();
            var reply = directory.request(target, "wait", new byte[] {7});
            try {
                assertTrue(HeldCall.ENTERED.await(5, TimeUnit.SECONDS));
                var stopping = CompletableFuture.runAsync(b::shutdown);
                await(() -> directory.targets(HeldCall.HOLD).isEmpty());
                assertEquals(1, HeldCall.CLOSED.getCount());
                HeldCall.RELEASE.countDown();
                assertArrayEquals(new byte[] {7}, reply.get(5, TimeUnit.SECONDS));
                stopping.get(10, TimeUnit.SECONDS);
                assertEquals(0, HeldCall.CLOSED.getCount());
            } finally {
                HeldCall.RELEASE.countDown();
            }
        }
    }
}
