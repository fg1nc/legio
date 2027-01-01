package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.reports.WebTheme;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class HttpAddressTest {
    private static final HttpSecurity TOKEN =
            HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", "operator-0123456789"));

    private static LegioNode legio;

    /** Known to the others by an address of the network, like the members of a real cluster. */
    @BeforeAll
    static void start() {
        legio = LegioNode.start(LegioConfig.builder()
                .clusterName("http-address-" + System.nanoTime())
                .clusterSecret("http-address-test-secret")
                .bindAddress("127.0.0.1")
                .publicAddress("192.0.2.10")
                .port(TestPorts.one())
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build());
    }

    @AfterAll
    static void stop() {
        legio.shutdown();
    }

    private static HttpApi api(InetAddress address, HttpSecurity security, String advertise) throws IOException {
        return HttpApi.start(
                legio,
                address,
                0,
                false,
                false,
                security,
                advertise,
                new HttpKeyLimit(512),
                null,
                WebTheme.DEFAULT,
                HttpApi.NO_TELEMETRY,
                null,
                DurableBatchesApi.DEFAULT_OBJECTS);
    }

    @Test
    void theDefaultDependsOnTheAccessControl() throws Exception {
        try (var open = api(null, HttpSecurity.NONE, null)) {
            assertEquals("127.0.0.1", open.address().getHostAddress());
        }
        try (var closed = api(null, TOKEN, null)) {
            assertTrue(closed.address().isAnyLocalAddress());
        }
    }

    @Test
    void aUrlThatLeadsToThisMachineOnlyIsNotToldToTheOthers() throws Exception {
        try (var open = api(null, HttpSecurity.NONE, null)) {
            assertEquals("http://127.0.0.1:" + open.port() + "/", open.url());
            assertFalse(open.published());
            assertNull(legio.memberAttributes().get(HttpApi.URL_ATTRIBUTE));
        }
        try (var proxied = api(null, HttpSecurity.NONE, "https://legio.example")) {
            assertTrue(proxied.published());
            assertEquals("https://legio.example/", legio.memberAttributes().get(HttpApi.URL_ATTRIBUTE));
        }
        try (var closed = api(null, TOKEN, null)) {
            assertEquals(
                    "http://192.0.2.10:" + closed.port() + "/",
                    legio.memberAttributes().get(HttpApi.URL_ATTRIBUTE));
        }
    }

    /** What the Docker image and the Helm chart set: IPv6 as well, as before this setting. */
    @Test
    void allZerosOpensIpv4AndIpv6() throws Exception {
        var all = HttpAddress.configured(Map.of(HttpAddress.VARIABLE, "0.0.0.0"));
        try (var api = api(all, TOKEN, null)) {
            assertTrue(api.address().isAnyLocalAddress());
            connect("127.0.0.1", api.port());
            assumeIpv6();
            connect("::1", api.port());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"::1", "[::1]"})
    void anIpv6AddressIsServed(String setting) throws Exception {
        assumeIpv6();
        var loopback = HttpAddress.configured(Map.of(HttpAddress.VARIABLE, setting));
        try (var api = api(loopback, HttpSecurity.NONE, null)) {
            connect("::1", api.port());
            assertThrows(IOException.class, () -> connect("127.0.0.1", api.port()));
            assertEquals("http://[0:0:0:0:0:0:0:1]:" + api.port() + "/", api.url());
        }
    }

    @Test
    void anUnsetOrBlankSettingLeavesTheDefault() {
        assertNull(HttpAddress.configured(Map.of()));
        assertNull(HttpAddress.configured(Map.of(HttpAddress.VARIABLE, " ")));
        assertEquals(HttpAddress.LOOPBACK, HttpAddress.configured(Map.of(HttpAddress.VARIABLE, " 127.0.0.1 ")));
    }

    /** 192.0.2.0/24 and 2001:db8::/32 are for documentation: no machine has them. */
    @ParameterizedTest
    @ValueSource(strings = {"127.0.0.1:8080", "[::1", "256.0.0.1", "http://127.0.0.1", "192.0.2.1", "2001:db8::1"})
    void aWrongAddressIsRefusedWithTheNameOfTheSetting(String setting) {
        var e = assertThrows(
                IllegalArgumentException.class, () -> HttpAddress.configured(Map.of(HttpAddress.VARIABLE, setting)));
        assertTrue(e.getMessage().startsWith("LEGIO_HTTP_BIND_ADDRESS: "), e.getMessage());
        assertTrue(e.getMessage().contains("'" + setting + "'"), e.getMessage());
    }

    private static void connect(String host, int port) throws IOException {
        try (var socket = new Socket()) {
            socket.connect(new InetSocketAddress(InetAddress.ofLiteral(host), port), 5_000);
        }
    }

    private static void assumeIpv6() {
        try {
            HttpAddress.probe(new InetSocketAddress(InetAddress.ofLiteral("::1"), 0));
        } catch (IOException | IllegalArgumentException e) {
            assumeTrue(false, "no IPv6 on this machine");
        }
    }
}
