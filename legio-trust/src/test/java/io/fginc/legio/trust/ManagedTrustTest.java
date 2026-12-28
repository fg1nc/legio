package io.fginc.legio.trust;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.TlsConfig;
import io.fginc.legio.spi.PeerDirectoryProvider;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ManagedTrustTest {
    private static final String PROFILE = """
            password=changeit
            secret=cluster-secret-test
            id=founder
            host=member.test
            authority=https://localhost
            lease=lease-token
            fingerprint=fingerprint
            """;

    @Test
    void configuredMemberPinsItsApprovedIdentity(@TempDir Path profile) throws IOException {
        Files.writeString(profile.resolve("node.properties"), PROFILE);
        var config = LegioConfig.builder()
                .environment(Map.of("LEGIO_TRUST_DIR", profile.toString()))
                .build();
        assertEquals("founder", config.nodeId());
        assertEquals("member.test", config.publicAddress());
        assertEquals(profile.resolve("node.p12"), config.tls().keyStore());
        assertEquals(profile.resolve("trust.p12"), config.tls().trustStore());
        assertEquals(TlsConfig.PeerVerification.HOSTNAME, config.tls().peerVerification());
        assertEquals(Duration.ZERO, config.tls().reloadInterval());
    }

    @ParameterizedTest
    @ValueSource(strings = {"password", "secret", "id", "host", "authority", "lease", "fingerprint"})
    void refusesMissingOrBlankFieldsAtConfigurationAndStartup(String key, @TempDir Path profile) throws IOException {
        var incomplete = PROFILE.replaceFirst("(?m)^" + key + "=.*", "");
        Files.writeString(profile.resolve("node.properties"), incomplete);
        var failure = assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder().trustedNode(profile).build());
        assertTrue(failure.getMessage().endsWith("Incomplete trust profile: " + key));
        Files.writeString(profile.resolve("node.properties"), incomplete + key + "=  \n");
        var startup = assertThrows(IOException.class, () -> PeerDirectoryProvider.managed(profile));
        assertEquals("Incomplete trust profile: " + key, startup.getMessage());
    }

    @Test
    void refusesToContactAnUnencryptedAuthority(@TempDir Path profile) throws IOException {
        Files.writeString(profile.resolve("node.properties"), PROFILE.replace("https:", "http:"));
        IOException failure = assertThrows(IOException.class, () -> PeerDirectoryProvider.managed(profile));
        assertTrue(failure.getMessage().contains("HTTPS required"));
    }
}
