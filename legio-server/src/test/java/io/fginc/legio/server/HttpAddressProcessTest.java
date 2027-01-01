package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.fginc.legio.TestPorts;
import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Who reaches the HTTP API of a real server process, from this machine and by its network address. */
@Timeout(120)
class HttpAddressProcessTest {
    private final int[] ports = TestPorts.free(2);
    private final HttpClient http =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

    @TempDir
    Path dir;

    private Process server;

    @AfterEach
    void stop() throws InterruptedException {
        http.close();
        if (server != null) server.destroyForcibly().waitFor();
    }

    @Test
    void withoutTokenOnlyThisMachineReachesTheApi() throws Exception {
        String lan = networkAddress();
        start();
        assertEquals(200, members("127.0.0.1"));
        assertThrows(IOException.class, () -> members(lan), "open to the network without a token");
        assertTrue(log().contains("HTTP API for this machine only"), this::log);
        assertTrue(log().contains("LEGIO_HTTP_BIND_ADDRESS"), this::log);
        assertFalse(log().contains("WARN"), this::log);
    }

    @Test
    void withATokenTheApiKeepsEveryInterface() throws Exception {
        String lan = networkAddress();
        start("--http-token-file=" + Files.writeString(dir.resolve("token"), "operator-0123456789"));
        assertEquals(401, members("127.0.0.1"));
        assertEquals(401, members(lan));
        assertFalse(log().contains("HTTP API for this machine only"), this::log);
        assertFalse(log().contains("open without a token"), this::log);
    }

    @Test
    void anAddressAskedForWithoutTokenIsServedWithAWarning() throws Exception {
        String lan = networkAddress();
        start("--http-bind-address=" + lan);
        assertEquals(200, members(lan));
        assertTrue(log().contains("WARN"), this::log);
        assertTrue(log().contains("HTTP API open without a token on " + lan), this::log);
    }

    @Test
    void aLostExtensionLeavesTheApiClosedOnEveryInterface() throws Exception {
        String lan = networkAddress();
        start("--extensions=absent");
        assertEquals(401, members("127.0.0.1"));
        assertEquals(401, members(lan));
        assertFalse(log().contains("open without a token"), this::log);
    }

    private void start(String... options) throws Exception {
        var builder = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        System.getProperty("legio.server.test.runtime"),
                        LegioServer.class.getName(),
                        "--cluster-name=http-address-" + ports[0],
                        "--multicast=false",
                        "--bind-address=127.0.0.1",
                        "--public-address=127.0.0.1",
                        "--persist-identity=false",
                        "--port=" + ports[0],
                        "--http-port=" + ports[1])
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(dir.resolve("log").toFile());
        builder.command().addAll(List.of(options));
        builder.environment().keySet().removeIf(k -> k.startsWith("LEGIO_") || k.startsWith("JAVA_"));
        server = builder.start();
        // The address is told right after the line that says the server is ready.
        for (int i = 0; i < 1_200 && server.isAlive(); i++) {
            if (log().contains("Web console: ")) return;
            TimeUnit.MILLISECONDS.sleep(50);
        }
        fail(log());
    }

    private int members(String host) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://" + host + ":" + ports[1] + "/members"));
        return http.send(request.build(), HttpResponse.BodyHandlers.discarding())
                .statusCode();
    }

    private static String networkAddress() throws IOException {
        for (var nic : NetworkInterface.networkInterfaces().toList()) {
            if (!nic.isUp() || nic.isLoopback()) continue;
            for (InetAddress address : nic.inetAddresses().toList()) {
                if (address instanceof Inet4Address) return address.getHostAddress();
            }
        }
        assumeTrue(false, "no network address besides the loopback one");
        return null;
    }

    private String log() {
        try {
            return Files.readString(dir.resolve("log"));
        } catch (IOException e) {
            return e.toString();
        }
    }
}
