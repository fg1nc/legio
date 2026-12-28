package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.api.LegioException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MemberTest {

    @Test
    void generatedAndFixedIdsKeepTheirSpelling() {
        for (String id : List.of(UUID.randomUUID().toString(), "a", "pod-0.zone_1", "x".repeat(253))) {
            for (String host : List.of(
                    "127.0.0.1",
                    "legio-0.svc.",
                    "::1",
                    "[::1]",
                    "fe80::a%en0",
                    "[fe80::1%12]",
                    "::ffff:192.0.2.1",
                    "h".repeat(253))) {
                Member member = new Member(id, host, 5701, true);
                assertEquals(id, member.uuid());
                assertEquals(host, member.address().host());
            }
        }
    }

    @Test
    void invalidFieldsAreRejectedWithoutEchoingTheInput() {
        for (String value :
                List.of("", "x".repeat(254), "a b", "a\tb", "a\rb", "a\nb", "a\033b", "a\u2028b", "a,b", "a/b")) {
            var id = assertThrows(IllegalArgumentException.class, () -> new Member(value, "host", 5701, false));
            var host = assertThrows(IllegalArgumentException.class, () -> new Member("pod", value, 5701, false));
            if (!value.isEmpty()) {
                assertFalse(id.getMessage().contains(value));
                assertFalse(host.getMessage().contains(value));
            }
        }
        for (String host : List.of("host:5701", "[::1", "fe80::1%", "::1%bad\nzone", "fe80::%x%y")) {
            assertThrows(IllegalArgumentException.class, () -> new Member("pod", host, 5701, false));
        }
    }

    @Test
    void invalidSettingsAreRejectedBeforeOpeningTheTransport() {
        for (String name : List.of("LEGIO_NODE_ID", "LEGIO_PUBLIC_ADDRESS")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> LegioConfig.builder()
                            .environment(Map.of(name, "pod\nother"))
                            .build());
        }
    }

    @Test
    void aBadStoredIdentityDoesNotLockTheDataDirectoryOrThePort(@TempDir Path directory) throws IOException {
        var config = LegioConfig.builder()
                .dataDir(directory)
                .bindAddress("127.0.0.1")
                .port(TestPorts.free(1)[0])
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .build();
        Path id = directory.resolve("node.id");
        Files.writeString(id, "bad\tid\n");
        assertThrows(LegioException.class, () -> LegioNode.start(config).close());
        Files.writeString(id, "pod-0\n");
        try (LegioNode node = LegioNode.start(config)) {
            assertEquals("pod-0", node.localMember().uuid());
        }
    }
}
