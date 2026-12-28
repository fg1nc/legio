package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.TestPorts;
import io.fginc.legio.reports.LocalMaintenance;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LocalMaintenanceTest {
    private static HttpResponse<String> get(HttpClient http, String base, String path, String... headers)
            throws Exception {
        var request = HttpRequest.newBuilder(URI.create(base + path));
        if (headers.length > 0) request.headers(headers);
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void onlyTheOwnerOfThisGenerationCanUseLocalMaintenance(@TempDir Path data) throws Exception {
        var config = LegioConfig.builder()
                .dataDir(data)
                .port(TestPorts.one())
                .bindAddress("127.0.0.1")
                .clusterName("admin-" + System.nanoTime())
                .multicast(false)
                .banner(false)
                .build();
        try (var legio = LegioNode.start(config);
                var http = HttpClient.newBuilder()
                        .proxy(HttpClient.Builder.NO_PROXY)
                        .build()) {
            var local = legio.info().members().stream()
                    .filter(MemberInfo::local)
                    .findFirst()
                    .orElseThrow();
            var id = local.member().uuid();
            long gen = local.generation();
            String cluster = config.clusterName();
            String url;
            String secret;
            String path = "cluster/maintenance";
            String header = "X-Legio-Local";
            try (var api = HttpApi.start(
                    legio,
                    0,
                    false,
                    true,
                    HttpSecurity.NONE,
                    null,
                    HttpKeyLimit.fromEnvironment(Map.of()),
                    config,
                    io.fginc.legio.reports.WebTheme.DEFAULT,
                    HttpApi.NO_TELEMETRY)) {
                url = api.url();
                secret = LocalMaintenance.credential(cluster, id, gen, url);
                assertNotNull(secret);
                assertNull(LocalMaintenance.credential(cluster, id, gen + 1, url));
                assertNull(LocalMaintenance.credential(cluster + "-other", id, gen, url));
                assertNull(LocalMaintenance.credential(cluster, id + "-other", gen, url));
                assertFalse(LocalMaintenance.loopback("http://127.0.0.1:8000@elsewhere/"));
                assertFalse(LocalMaintenance.loopback("http://localhost:8000/"));
                assertFalse(LocalMaintenance.loopback("http://192.168.1.1:8000/"));
                assertFalse(get(http, url, "info?format=json").body().contains(secret));
                assertEquals(403, get(http, url, path).statusCode());
                assertEquals(403, get(http, url, path, header, "bad").statusCode());
                assertEquals(
                        403,
                        get(http, url, path, header, secret, "X-Forwarded-For", "127.0.0.1")
                                .statusCode());
                assertEquals(
                        403,
                        get(http, url, path, header, secret, "Origin", "http://localhost")
                                .statusCode());
                assertEquals(
                        403,
                        get(http, url, path, header, secret, header, secret).statusCode());
                assertEquals(
                        403, get(http, url, "cluster/audit", header, secret).statusCode());
                assertEquals(200, get(http, url, path, header, secret).statusCode());
                assertEquals(
                        200,
                        get(http, url, path + "?value=preview&key=" + id + "%40" + gen, header, secret)
                                .statusCode());
                assertEquals(
                        409,
                        get(http, url, path + "?value=preview&key=" + id + "%40" + (gen + 1), header, secret)
                                .statusCode());
                assertFalse(legio.inMaintenance());
            }
            assertNull(LocalMaintenance.credential(cluster, id, gen, url));
            var secured = HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", "explicit-operator-credential"));
            try (var api = HttpApi.start(
                    legio,
                    0,
                    false,
                    true,
                    secured,
                    null,
                    HttpKeyLimit.fromEnvironment(Map.of()),
                    config,
                    io.fginc.legio.reports.WebTheme.DEFAULT,
                    HttpApi.NO_TELEMETRY)) {
                assertNull(LocalMaintenance.credential(cluster, id, gen, api.url()));
                assertEquals(401, get(http, api.url(), path, header, secret).statusCode());
                assertEquals(
                        200,
                        get(http, api.url(), path, "Authorization", "Bearer explicit-operator-credential")
                                .statusCode());
            }
        }
    }

    @Test
    void networkAndFixedIdentitiesNeverAcquireAnAutomaticCredential(@TempDir Path data) {
        var config = LegioConfig.builder()
                .dataDir(data)
                .port(TestPorts.one())
                .bindAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .build();
        String url = "http://127.0.0.1:8080/";
        try (var node = LegioNode.start(config)) {
            assertNull(MaintenanceAccess.create(
                    node, LegioConfig.builder().insecure(true).build(), HttpSecurity.NONE, url, 8080));
            assertNull(MaintenanceAccess.create(
                    node, LegioConfig.builder().nodeId("fixed").build(), HttpSecurity.NONE, url, 8080));
            assertNull(MaintenanceAccess.create(node, config, HttpSecurity.NONE, url, 8081));
            assertNull(MaintenanceAccess.create(node, config, HttpSecurity.NONE, "http://example.test:8080/", 8080));
        }
    }
}
