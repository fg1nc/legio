package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.test.ClientTlsServer;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import org.junit.jupiter.api.Test;

class NuntiusConfigTest {
    @Test
    void rejectsMissingOrMalformedSettingsBeforeConnecting() {
        assertThrows(IllegalArgumentException.class, () -> NuntiusConfig.connect(key -> null));
        for (String value :
                java.util.List.of("", "http://host,", "http://host,https://host", "http://user:pass@host")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> NuntiusConfig.connect(Map.of(NuntiusConfig.SERVERS, value)::get));
        }
        var invalid = Map.of(NuntiusConfig.SERVERS, "https://host", NuntiusConfig.TOKEN, "secret\r\n");
        var error = assertThrows(IllegalArgumentException.class, () -> NuntiusConfig.connect(invalid::get));
        assertFalse(error.getMessage().contains("secret"));
    }

    @Test
    void rejectsMalformedOrNonPositiveTimeouts() {
        var config = new NuntiusConfig();
        for (Duration timeout : List.of(Duration.ZERO, Duration.ofSeconds(-1))) {
            assertThrows(IllegalArgumentException.class, () -> config.requestTimeout(timeout));
            assertThrows(IllegalArgumentException.class, () -> config.connectTimeout(timeout));
        }
        assertThrows(NullPointerException.class, () -> config.sslContext(null));
        for (String name : List.of(NuntiusConfig.REQUEST_TIMEOUT, NuntiusConfig.CONNECT_TIMEOUT)) {
            for (String value : List.of("", "30s", "PT0S", "-PT1S", "PTbad")) {
                var settings = Map.of(NuntiusConfig.SERVERS, "https://host", name, value);
                var error = assertThrows(IllegalArgumentException.class, () -> NuntiusConfig.connect(settings::get));
                assertTrue(error.getMessage().contains(name));
            }
        }
    }

    @Test
    void waitsAreAddedToTheConfiguredBudgetAndDoNotChangeOtherClients() throws Exception {
        var uri = URI.create("http://localhost:8080");
        var defaults = new NuntiusConfig();
        var configured = defaults.requestTimeout(Duration.ofMillis(1200)).connectTimeout(Duration.ofSeconds(3));
        assertEquals(Duration.ofHours(1), defaults.longTimeout(300000));
        assertEquals(Duration.ofMillis(301200), configured.longTimeout(300000));
        assertEquals(Duration.ofSeconds(2), defaults.atMost(Duration.ofSeconds(2)));
        assertEquals(Duration.ofMillis(1200), configured.atMost(Duration.ofSeconds(2)));
        var http = configured.httpClient();
        try {
            assertEquals(Duration.ofSeconds(3), http.connectTimeout().orElseThrow());
        } finally {
            new ClientTransport(http).close();
        }
        try (var normal = defaults.connect(uri, null);
                var custom = configured.connect(uri, null)) {
            assertEquals(
                    Duration.ofSeconds(360),
                    normal.portableRequest("latch/await", "", 300000, null)
                            .timeout()
                            .orElseThrow());
            assertEquals(
                    Duration.ofMillis(301200),
                    custom.portableRequest("latch/await", "", 300000, null)
                            .timeout()
                            .orElseThrow());
        }
    }

    @Test
    void tlsAndRequestTimeoutAreLocalToThisClient() throws Exception {
        SSLContext original = SSLContext.getDefault();
        try (var server = new ClientTlsServer();
                var direct = new NuntiusConfig()
                        .sslContext(server.context())
                        .requestTimeout(Duration.ofSeconds(2))
                        .connect(server.origin(), null);
                var normal = Nuntius.connect(server.origin())) {
            server.verify(direct);
            var untrusted = assertThrows(
                    LegioException.class, () -> normal.map("cities").get("FR"));
            assertInstanceOf(SSLHandshakeException.class, untrusted.getCause());
            assertSame(original, SSLContext.getDefault());
        }
    }
}
