package io.fginc.legio.console;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import io.fginc.legio.cli.ClusterTrust;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

/// Standalone issuer. Administrative endpoints never listen on the enrollment socket.
final class TrustAdmin implements AutoCloseable {
    private final ClusterTrust trust;
    private final String observer;
    private final String maintenanceAdmin;
    private final HttpsServer members;
    private final HttpServer local;
    private final String origin;
    private final String token;
    private final Semaphore slots = new Semaphore(64);

    static void serve(java.io.PrintStream output) throws IOException {
        var trust = new ClusterTrust(ClusterTrust.directory(System.getenv()));
        var admin =
                new TrustAdmin(trust, System.getenv("LEGIO_TRUST_OBSERVER"), System.getenv("LEGIO_MAINTENANCE_ADMIN"));
        Runtime.getRuntime().addShutdownHook(new Thread(admin::close));
        output.println("Enrollment: " + trust.endpoint());
        output.println("Private administrator link (keep secret): " + admin.link());
    }

    TrustAdmin(ClusterTrust trust) throws IOException {
        this(trust, null);
    }

    TrustAdmin(ClusterTrust trust, String observer) throws IOException {
        this(trust, observer, null);
    }

    TrustAdmin(ClusterTrust trust, String observer, String maintenanceAdmin) throws IOException {
        this.maintenanceAdmin = maintenanceAdmin;
        this.trust = trust;
        this.observer = observer;
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        token = HexFormat.of().formatHex(key);
        var context = trust.context();
        members = HttpsServer.create();
        members.setHttpsConfigurator(new HttpsConfigurator(context) {
            @Override
            public void configure(HttpsParameters params) {
                var options = context.getDefaultSSLParameters();
                options.setProtocols(new String[] {"TLSv1.3"});
                params.setSSLParameters(options);
            }
        });
        members.createContext("/", x -> handle(x, false));
        members.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        var uri = trust.endpoint();
        members.bind(new InetSocketAddress(uri.getHost(), uri.getPort()), 64);
        members.start();
        try {
            local = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
            origin = "http://127.0.0.1:" + local.getAddress().getPort();
            local.createContext("/", x -> handle(x, true));
            local.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            local.start();
        } catch (IOException | RuntimeException error) {
            members.stop(0);
            throw error;
        }
    }

    String link() {
        return origin + "/#" + token;
    }

    @Override
    public void close() {
        local.stop(0);
        members.stop(0);
    }

    private void handle(HttpExchange x, boolean admin) throws IOException {
        try (x) {
            var headers = x.getResponseHeaders();
            headers.set("Cache-Control", "no-store");
            headers.set("X-Content-Type-Options", "nosniff");
            headers.set(
                    "Content-Security-Policy",
                    "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'");
            headers.set("Referrer-Policy", "no-referrer");
            if (!slots.tryAcquire()) {
                empty(x, 503);
                return;
            }
            try {
                String path = x.getRequestURI().toString();
                if (admin) admin(x, path);
                else member(x, path);
            } catch (IllegalArgumentException ex) {
                if (x.getResponseCode() == -1) empty(x, 409);
            } catch (IOException ex) {
                if (x.getResponseCode() == -1) empty(x, 503);
            } finally {
                slots.release();
            }
        }
    }

    private static String bearer(HttpExchange x) {
        String auth = x.getRequestHeaders().getFirst("Authorization");
        return auth != null && auth.startsWith("Bearer ") ? auth.substring(7) : "";
    }

    private void member(HttpExchange x, String path) throws IOException {
        String credential = bearer(x);
        if (!credential.matches("[a-f0-9]{64}")) {
            empty(x, 403);
            return;
        }
        switch (x.getRequestMethod() + " " + path) {
            case "POST /v1/enroll" -> {
                byte[] csr = x.getRequestBody().readNBytes(8193);
                empty(x, trust.submit(credential, x.getRequestHeaders().getFirst("X-Legio-Receipt"), csr) ? 202 : 403);
            }
            case "POST /v1/collect" -> {
                byte[] grant = trust.collect(credential);
                if (grant == null || grant.length == 0) empty(x, grant == null ? 403 : 202);
                else send(x, "application/octet-stream", grant);
            }
            case "GET /v1/maintenance-admin", "GET /v1/maintenance-target" -> {
                String target = path.endsWith("-target") ? x.getRequestHeaders().getFirst("X-Legio-Target") : null;
                String peer = path.endsWith("-target") && target == null
                        ? null
                        : trust.maintenancePeer(credential, maintenanceAdmin, target);
                if (peer == null) empty(x, 403);
                else send(x, "text/plain", peer.getBytes(StandardCharsets.US_ASCII));
            }
            case "GET /v1/observations" -> {
                String list = trust.observations(credential, observer);
                if (list == null) empty(x, 403);
                else send(x, "text/plain", list.getBytes(StandardCharsets.US_ASCII));
            }
            case "GET /v1/lease" -> {
                String list = trust.lease(credential);
                if (list == null) empty(x, 403);
                else send(x, "text/plain", list.getBytes(StandardCharsets.US_ASCII));
            }
            default -> empty(x, 404);
        }
    }

    private void admin(HttpExchange x, String path) throws IOException {
        if (!origin.equals("http://" + x.getRequestHeaders().getFirst("Host"))) {
            empty(x, 403);
            return;
        }
        boolean read = x.getRequestMethod().equals("GET");
        if (read && (path.equals("/") || path.equals("/trust.js") || path.equals("/trust.css"))) {
            String file = path.equals("/") ? "/index.html" : path;
            String mime = path.equals("/") ? "text/html" : path.endsWith(".js") ? "text/javascript" : "text/css";
            try (var in = TrustAdmin.class.getResourceAsStream("trust" + file)) {
                if (in == null) empty(x, 404);
                else send(x, mime + "; charset=utf-8", in.readAllBytes());
            }
            return;
        }
        if (!MessageDigest.isEqual(
                token.getBytes(StandardCharsets.US_ASCII), bearer(x).getBytes(StandardCharsets.US_ASCII))) {
            empty(x, 403);
            return;
        }
        if (read && path.equals("/admin/nodes")) {
            send(x, "text/plain; charset=utf-8", trust.nodes().getBytes(StandardCharsets.UTF_8));
            return;
        }
        if (!x.getRequestMethod().equals("POST")
                || !origin.equals(x.getRequestHeaders().getFirst("Origin"))
                || !path.matches("/admin/(approve|quarantine|resume|revoke)")) {
            empty(x, 403);
            return;
        }
        byte[] bytes = x.getRequestBody().readNBytes(160);
        String[] parts = new String(bytes, StandardCharsets.US_ASCII).split("\\t", -1);
        if (bytes.length == 160 || parts.length != 2) {
            empty(x, 400);
            return;
        }
        trust.decide(path.substring(7), parts[0], parts[1]);
        empty(x, 204);
    }

    private static void send(HttpExchange x, String type, byte[] content) throws IOException {
        x.getResponseHeaders().set("Content-Type", type);
        x.sendResponseHeaders(200, content.length);
        x.getResponseBody().write(content);
    }

    private static void empty(HttpExchange x, int status) throws IOException {
        x.sendResponseHeaders(status, -1);
    }
}
