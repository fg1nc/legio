package io.fginc.legio.test;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/** Local HTTPS endpoint with a fresh certificate trusted only by the supplied context. */
public final class ClientTlsServer implements AutoCloseable {
    private final SSLContext client;
    private final HttpsServer server;
    private final CountDownLatch blocked = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    public ClientTlsServer() throws Exception {
        String password = "test-only";
        Path directory = Files.createTempDirectory("nuntius-tls-");
        Path store = directory.resolve("server.p12");
        KeyStore keys;
        try {
            var command = Path.of(System.getProperty("java.home"), "bin", "keytool");
            var process = new ProcessBuilder(
                            command.toString(),
                            "-genkeypair",
                            "-alias",
                            "server",
                            "-keyalg",
                            "EC",
                            "-groupname",
                            "secp256r1",
                            "-dname",
                            "CN=localhost",
                            "-ext",
                            "san=ip:127.0.0.1",
                            "-validity",
                            "2",
                            "-storetype",
                            "PKCS12",
                            "-keystore",
                            store.toString(),
                            "-storepass",
                            password)
                    .inheritIO()
                    .start();
            try {
                assertTrue(process.waitFor(45, TimeUnit.SECONDS));
                assertEquals(0, process.exitValue());
            } finally {
                process.destroyForcibly();
            }
            keys = KeyStore.getInstance(store.toFile(), password.toCharArray());
        } finally {
            Files.deleteIfExists(store);
            Files.deleteIfExists(directory);
        }

        var managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        managers.init(keys, password.toCharArray());
        var tls = SSLContext.getInstance("TLS");
        tls.init(managers.getKeyManagers(), null, null);
        var trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("server", keys.getCertificate("server"));
        var trusted = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trusted.init(trust);
        client = SSLContext.getInstance("TLS");
        client.init(null, trusted.getTrustManagers(), null);

        server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(tls));
        server.createContext("/health/ready", exchange -> {
            try (exchange) {
                exchange.getResponseHeaders().set("X-Legio-Protocol", "nuntius/1");
                exchange.sendResponseHeaders(200, -1);
            }
        });
        server.createContext("/v1/maps/cities/entries/FR", exchange -> {
            try (exchange) {
                var bytes = "Paris".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.createContext("/v1/maps/cities/entries/blocked", exchange -> {
            try (exchange) {
                blocked.countDown();
                release.await();
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
    }

    public SSLContext context() {
        return client;
    }

    public URI origin() {
        return URI.create("https://127.0.0.1:" + server.getAddress().getPort());
    }

    public void verify(Legio legio) throws Exception {
        var cities = legio.map("cities");
        assertEquals("Paris", cities.get("FR"));
        assertEquals("Paris", cities.getAsync("FR").get(5, TimeUnit.SECONDS));
        var pending = cities.getAsync("blocked");
        try {
            assertTrue(blocked.await(5, TimeUnit.SECONDS));
            var error = assertThrows(ExecutionException.class, () -> pending.get(5, TimeUnit.SECONDS));
            assertInstanceOf(
                    HttpTimeoutException.class,
                    assertInstanceOf(LegioException.class, error.getCause()).getCause());
        } finally {
            release.countDown();
        }
    }

    @Override
    public void close() {
        release.countDown();
        server.stop(0);
    }
}
