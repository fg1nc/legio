package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TlsConfig;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The HTTPS certificate changes while the API serves, with its own store or the one of the member. */
class HttpsReloadTest {

    private static final String PASSWORD = "test-only";
    private static final String TOKEN = "https-reload-operator-token";

    @TempDir
    Path dir;

    @Test
    void theApiFollowsItsOwnStoreAndReportsARefusedOne() throws Exception {
        Path live = dir.resolve("live.p12");
        Path first = generate("first");
        Path second = generate("second");
        Files.copy(first, live);
        serve(
                node(null),
                HttpSecurity.fromEnvironment(Map.of(
                        "LEGIO_HTTP_TLS",
                        "true",
                        "LEGIO_HTTP_TLS_KEYSTORE",
                        live.toString(),
                        "LEGIO_HTTP_TLS_KEYSTORE_PASSWORD",
                        PASSWORD,
                        "LEGIO_TLS_RELOAD_INTERVAL_MS",
                        "0",
                        "LEGIO_HTTP_TOKEN",
                        TOKEN)),
                () -> Files.writeString(live, "half"),
                () -> replace(second, live),
                "Cannot read the TLS key store",
                first,
                second);
    }

    /** The two files of a certificate for HTTPS alone, replaced one after the other. */
    @Test
    void theApiFollowsPemFiles() throws Exception {
        Path first = generate("first");
        Path second = generate("second");
        Path certificate = dir.resolve("tls.crt");
        Path key = dir.resolve("tls.key");
        KeyStore old = open(first);
        KeyStore next = open(second);
        char[] password = PASSWORD.toCharArray();
        pem(certificate, "CERTIFICATE", old.getCertificate("https").getEncoded());
        pem(key, "PRIVATE KEY", old.getKey("https", password).getEncoded());
        Map<String, String> env = Map.of(
                "LEGIO_HTTP_TLS",
                "true",
                "LEGIO_HTTP_TLS_CERTIFICATE",
                certificate.toString(),
                "LEGIO_HTTP_TLS_PRIVATE_KEY",
                key.toString(),
                "LEGIO_TLS_RELOAD_INTERVAL_MS",
                "0",
                "LEGIO_HTTP_TOKEN",
                TOKEN);
        serve(
                node(null),
                HttpSecurity.fromEnvironment(env),
                () -> pem(
                        certificate, "CERTIFICATE", next.getCertificate("https").getEncoded()),
                () -> pem(key, "PRIVATE KEY", next.getKey("https", password).getEncoded()),
                "does not match its private key",
                first,
                second);

        for (var wrong : Map.of("LEGIO_HTTP_TLS_PRIVATE_KEY", "", "LEGIO_HTTP_TLS_KEYSTORE", first.toString())
                .entrySet()) {
            Map<String, String> changed = new HashMap<>(env);
            changed.put(wrong.getKey(), wrong.getValue());
            String message = assertThrows(IllegalArgumentException.class, () -> HttpSecurity.fromEnvironment(changed))
                    .getMessage();
            assertTrue(message.contains(wrong.getKey()), message);
        }
    }

    private static void pem(Path file, String type, byte[] der) throws Exception {
        Files.writeString(
                file,
                "-----BEGIN " + type + "-----\n" + Base64.getMimeEncoder().encodeToString(der) + "\n-----END " + type
                        + "-----\n");
    }

    private static void replace(Path from, Path to) throws Exception {
        Path next = to.resolveSibling("next.p12");
        Files.copy(from, next);
        Files.move(next, to, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private interface Step {
        void run() throws Exception;
    }

    @Test
    void theApiFollowsTheStoreOfTheMember() throws Exception {
        Path live = dir.resolve("live.p12");
        Path first = generate("first");
        Path second = generate("second");
        Files.copy(first, live);
        TlsConfig tls = TlsConfig.fromEnvironment(Map.of(
                "LEGIO_TLS_KEYSTORE",
                live.toString(),
                "LEGIO_TLS_KEYSTORE_PASSWORD",
                PASSWORD,
                "LEGIO_TLS_RELOAD_INTERVAL_MS",
                "0"));
        serve(
                node(tls),
                HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", TOKEN), tls),
                () -> Files.writeString(live, "half"),
                () -> replace(second, live),
                "Cannot read the TLS key store",
                first,
                second);
    }

    private void serve(
            LegioNode node, HttpSecurity security, Step half, Step whole, String failure, Path first, Path second)
            throws Exception {
        try (node) {
            HttpApi api = HttpApi.start(node, 0, false, false, security, null);
            try {
                URI tls = URI.create("https://localhost:" + api.port() + "/cluster/tls");
                assertEquals("CN=first", presented(tls, first));
                assertEquals(401, send(tls, "POST", null, first).statusCode());

                half.run();
                var refused = send(tls, "POST", TOKEN, first);
                assertEquals(409, refused.statusCode());
                assertTrue(refused.body().contains("\"failures\":1"), refused.body());
                assertTrue(refused.body().contains(failure), refused.body());
                String metrics =
                        send(tls.resolve("/metrics"), "GET", TOKEN, first).body();
                assertTrue(metrics.contains("\nlegio_tls_reload_failing 1\n"), metrics);
                assertTrue(metrics.contains("\nlegio_tls_reload_failures_total 1\n"), metrics);

                whole.run();
                var accepted = send(tls, "POST", TOKEN, first);
                assertEquals(200, accepted.statusCode(), accepted.body());
                assertTrue(accepted.body().contains("\"reloads\":1"), accepted.body());
                assertTrue(accepted.body().contains("\"failure\":null"), accepted.body());
                assertEquals("CN=second", presented(tls, second));
                metrics = send(tls.resolve("/metrics"), "GET", TOKEN, second).body();
                assertTrue(metrics.contains("\nlegio_tls_reload_failing 0\n"), metrics);
                long expiry = node.tlsStatus().orElseThrow().expires().getEpochSecond();
                assertTrue(
                        metrics.contains("\nlegio_tls_certificate_expiry_timestamp_seconds " + expiry + "\n"), metrics);
            } finally {
                api.stop();
            }
        }
    }

    @Test
    void aMemberWithoutTlsHasNothingToReload() throws Exception {
        try (LegioNode node = node(null)) {
            HttpApi api = HttpApi.start(node, 0, false, false);
            try (HttpClient client = HttpClient.newHttpClient()) {
                URI uri = URI.create("http://localhost:" + api.port() + "/");
                assertEquals(
                        404,
                        client.send(
                                        HttpRequest.newBuilder(uri.resolve("/cluster/tls"))
                                                .build(),
                                        HttpResponse.BodyHandlers.ofString())
                                .statusCode());
                String metrics = client.send(
                                HttpRequest.newBuilder(uri.resolve("/metrics")).build(),
                                HttpResponse.BodyHandlers.ofString())
                        .body();
                assertTrue(!metrics.contains("legio_tls_"), metrics);
            } finally {
                api.stop();
            }
        }
    }

    private static LegioNode node(TlsConfig tls) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .clusterName("https-reload-" + System.nanoTime())
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(io.fginc.legio.TestPorts.one())
                .multicast(false)
                .persistIdentity(false)
                .banner(false);
        if (tls != null) builder.tls(tls);
        return LegioNode.start(builder.build());
    }

    private static String presented(URI uri, Path trusted) throws Exception {
        try (HttpClient client = client(trusted)) {
            var response = client.send(
                    HttpRequest.newBuilder(uri.resolve("/health/live")).build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(200, response.statusCode());
            return ((X509Certificate) response.sslSession().orElseThrow().getPeerCertificates()[0])
                    .getSubjectX500Principal()
                    .getName();
        }
    }

    private static HttpResponse<String> send(URI uri, String method, String token, Path trusted) throws Exception {
        try (HttpClient client = client(trusted)) {
            var request = HttpRequest.newBuilder(uri).method(method, HttpRequest.BodyPublishers.noBody());
            if (token != null) request.header("Authorization", "Bearer " + token);
            return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    private static KeyStore open(Path path) throws Exception {
        KeyStore store = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(path)) {
            store.load(in, PASSWORD.toCharArray());
        }
        return store;
    }

    /** A new client each time, hence a new connection. */
    private static HttpClient client(Path trusted) throws Exception {
        KeyStore store = open(trusted);
        TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(store);
        SSLContext context = SSLContext.getInstance("TLSv1.3");
        context.init(null, trust.getTrustManagers(), null);
        return HttpClient.newBuilder().sslContext(context).build();
    }

    private Path generate(String name) throws Exception {
        Path store = dir.resolve(name + ".p12");
        Process keytool = new ProcessBuilder(List.of(
                        Path.of(System.getProperty("java.home"), "bin", "keytool")
                                .toString(),
                        "-genkeypair",
                        "-alias",
                        "https",
                        "-keyalg",
                        "EC",
                        "-groupname",
                        "secp256r1",
                        "-dname",
                        "CN=" + name,
                        "-ext",
                        "san=ip:127.0.0.1,dns:localhost",
                        "-validity",
                        "2",
                        "-storetype",
                        "PKCS12",
                        "-keystore",
                        store.toString(),
                        "-storepass",
                        PASSWORD))
                .redirectErrorStream(true)
                .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        return store;
    }
}
