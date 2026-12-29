package io.fginc.legio.internal.node;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioAccess;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.TestPorts;
import io.fginc.legio.internal.cluster.SwimMembership;
import io.fginc.legio.spi.Connector;
import io.fginc.legio.spi.MemberService;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.ServiceDirectory.Target;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ServiceRegistryTest {
    private static final Capability A = new Capability("example.a", 1);
    private static final Capability B = new Capability("example.b", 1);

    private record Provider(Capability capability, List<Capability> requires) implements MemberService {
        @Override
        public byte[] handle(Request request) {
            throw new AssertionError();
        }
    }

    @Test
    void onlyRequestedProvidersAndTheirDependenciesAreStartedInDependencyOrder() {
        var a = new Provider(A, List.of(B));
        var b = new Provider(B, List.of());
        var all = List.<MemberService>of(a, b);
        assertEquals(
                List.of(b, a),
                List.copyOf(ServiceRegistry.resolve(List.of(A, B), all).values()));
        assertEquals(
                List.of(b), List.copyOf(ServiceRegistry.resolve(List.of(B), all).values()));
        assertTrue(ServiceRegistry.resolve(List.of(), all).isEmpty());
    }

    @Test
    void duplicateMissingOrCyclicProvidersAreRefusedBeforeAdmission() {
        var a = new Provider(A, List.of(B));
        var b = new Provider(B, List.of(A));
        assertThrows(IllegalArgumentException.class, () -> ServiceRegistry.resolve(List.of(A), List.of(a, b)));
        assertThrows(IllegalArgumentException.class, () -> ServiceRegistry.resolve(List.of(A), List.of(a)));
        var plain = new Provider(A, List.of());
        assertThrows(IllegalArgumentException.class, () -> ServiceRegistry.resolve(List.of(A), List.of(plain, plain)));
    }

    private record Descriptor(Capability service, Capability capability) implements Connector {}

    @Test
    void descriptorsAreScopedToActiveServicesAndCannotOverflowTheAdvertisement() {
        var reader = new Descriptor(A, new Capability("example.a.reader", 2));
        var active = Map.<Capability, MemberService>of(A, new Provider(A, List.of()));
        var resolved = ServiceRegistry.describe(
                active, List.of(reader, new Descriptor(B, new Capability("example.b.reader", 2))));
        assertEquals(Set.of(A, reader.capability()), resolved.capabilities());
        assertEquals("+example.a.reader@2,example.a@1", resolved.advertisement());
        assertThrows(IllegalArgumentException.class, () -> ServiceRegistry.describe(active, List.of(reader, reader)));
        assertThrows(
                IllegalArgumentException.class, () -> ServiceRegistry.describe(active, List.of(new Descriptor(A, B))));
        var many = java.util.stream.IntStream.range(1, 100)
                .<Connector>mapToObj(i -> new Descriptor(A, new Capability("example.a.reader", i)))
                .toList();
        assertThrows(IllegalArgumentException.class, () -> ServiceRegistry.describe(active, many));
    }

    @Test
    void serviceNamesCannotInjectAdvertisements() {
        assertThrows(IllegalArgumentException.class, () -> new Capability("a@1,b", 1));
        assertThrows(IllegalArgumentException.class, () -> new Capability("a", 0));
    }

    @Test
    void receiverRechecksGenerationVersionAndMaintenanceEvenWithAnOldView() throws Exception {
        var echo = new Capability("test.echo", 1);
        var node = new Node(
                LegioConfig.builder()
                        .port(TestPorts.one())
                        .multicast(false)
                        .persistIdentity(false)
                        .service(echo)
                        .build(),
                LegioAccess.queries());
        try (var member = LegioAccess.start(node)) {
            var directory = member.serviceDirectory();
            var reader = new Capability("test.echo.reader", 2);
            var target = directory.targets(echo, Set.of(reader)).getFirst();
            assertTrue(directory.eligible(target, Set.of(reader)));
            assertFalse(directory.eligible(target, Set.of(reader, A)));
            assertFalse(directory.eligible(new Target(target.uuid(), target.generation() - 1, echo), Set.of(reader)));
            assertFalse(directory.eligible(new Target("unknown", target.generation(), echo), Set.of()));
            assertTrue(directory.targets(reader).isEmpty());
            assertTrue(directory.targets(echo, Set.of(reader, A)).isEmpty());
            assertTrue(directory
                    .targets(echo, Set.of(new Capability(reader.name(), 1)))
                    .isEmpty());
            assertRefused(node, new Target(target.uuid(), target.generation() - 1, echo), "Stale");
            assertRefused(
                    node,
                    new Target(target.uuid(), target.generation(), new Capability("test.echo", 2)),
                    "Unsupported");
            var swim = (SwimMembership) node.membership();
            swim.maintenanceRequested(true);
            assertFalse(directory.eligible(target, Set.of(reader)));
            assertRefused(node, target, "unavailable");
            assertTrue(directory.targets(echo, Set.of(reader)).isEmpty());
            swim.maintenanceRequested(false);
            assertTrue(directory.eligible(target, Set.of(reader)));
            assertEquals(1, directory.request(target, "count", new byte[0]).join()[0]);
        }
    }

    private static void assertRefused(Node node, Target target, String reason) throws Exception {
        var request = new ServiceRegistry.Call(target, 42, "count", 1000000000L, new byte[0]);
        var reply = assertInstanceOf(
                ServiceRegistry.Reply.class, node.messenger().call(node.self().address(), request));
        assertEquals(42, reply.id());
        assertTrue(reply.refusal().contains(reason), reply.refusal());
        assertNull(reply.payload());
    }
}
