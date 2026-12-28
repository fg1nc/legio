package io.fginc.legio.server.testing;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.server.spi.AdminAction;
import io.fginc.legio.server.spi.ServerExtension;
import io.fginc.legio.server.spi.SignIn;
import io.fginc.legio.spi.MemberService;
import java.net.InetAddress;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * What {@code legio-server} expects of every extension. Extend this class in the tests of yours, whose
 * class path must hold its jars, {@code legio-server} and their {@code META-INF/services} files.
 */
@Timeout(60)
public abstract class ServerExtensionContract {

    /** The name of the extension, as written in {@code LEGIO_EXTENSIONS}. */
    protected abstract String name();

    /** Variables with which the extension starts. */
    protected abstract Map<String, String> environment();

    @Test
    public void isInstalledOnceUnderAValidName() {
        assertTrue(name().matches(ServerExtension.Provider.NAME), name());
        assertNotNull(provider());
    }

    @Test
    public void isMadeForTheContractsOfThisServer() {
        assertEquals(ServerExtension.CONTRACT, provider().contract());
    }

    @Test
    public void bringsEachMemberServiceItAsksFor() {
        try (var extension = provider().start(environment())) {
            for (var capability : extension.services()) {
                long providers = ServiceLoader.load(MemberService.class).stream()
                        .filter(p -> p.get().capability().equals(capability))
                        .count();
                assertEquals(1, providers, capability::toString);
            }
        }
    }

    @Test
    public void refusesACallerThatProvesNothing() {
        started(extension -> extension.signIn().ifPresent(signIn -> {
            for (String value :
                    new String[] {null, "", "Bearer", "Bearer ", "Bearer unknown", "Basic Og==", "\u0000é"}) {
                var access = assertDoesNotThrow(() -> signIn.signIn(request(value)));
                assertEquals(Optional.empty(), access, () -> "Authorization: " + value);
            }
        }));
    }

    @Test
    public void auditsRefusalsAsWellAsChanges() {
        started(extension -> extension.audit().ifPresent(audit -> {
            for (var result : List.of("accepted", "refused", "error")) {
                assertDoesNotThrow(() -> audit.record(new AdminAction(
                        Instant.EPOCH, "member", 1, "127.0.0.1", "operator", "state.frozen", result, 200)));
            }
        }));
    }

    @Test
    public void closesWithoutHavingJoined() {
        assertDoesNotThrow(() -> provider().start(environment()).close());
    }

    private ServerExtension.Provider provider() {
        var matches = ServiceLoader.load(ServerExtension.Provider.class).stream()
                .map(ServiceLoader.Provider::get)
                .filter(p -> p.name().equals(name()))
                .toList();
        assertEquals(1, matches.size(), "providers named " + name());
        return matches.getFirst();
    }

    private void started(java.util.function.Consumer<ServerExtension> check) {
        try (var extension = provider().start(environment())) {
            var config = LegioConfig.builder()
                    .multicast(false)
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .persistIdentity(false)
                    .banner(false);
            extension.services().forEach(config::service);
            try (var node = LegioNode.start(config.build())) {
                extension.joined(node);
                check.accept(extension);
            }
        }
    }

    private static SignIn.Request request(String authorization) {
        return new SignIn.Request() {
            @Override
            public Optional<String> header(String name) {
                return name.equalsIgnoreCase("Authorization") ? Optional.ofNullable(authorization) : Optional.empty();
            }

            @Override
            public InetAddress source() {
                return InetAddress.getLoopbackAddress();
            }

            @Override
            public boolean secure() {
                return true;
            }
        };
    }
}
