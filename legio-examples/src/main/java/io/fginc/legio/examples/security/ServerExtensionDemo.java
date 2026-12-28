package io.fginc.legio.examples.security;

import io.fginc.legio.examples.*;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/** Ajouter à {@code legio-server} une connexion et un audit, avec {@link BadgeExtension}, sans le recompiler. */
public final class ServerExtensionDemo {
    // Identifiants de démonstration, sur la boucle locale uniquement.
    private static final String ALICE = "Badge badge-de-demo-1";
    private static final String CHIEF = "Badge badge-de-demo-2";
    private static final String TOKEN = "demo-operator-token-c";

    private ServerExtensionDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("server-extension");
    }

    public static void run(DemoOutput out) throws Exception {
        Path audit = Files.createTempFile("legio-badges", ".log");
        try (var http = HttpClient.newHttpClient()) {
            out.step("Un serveur avec l’extension « badges »");
            int[] ports = ChildServer.ports(4);
            var server = start(ports[0], ports[1], "badges", audit);
            try {
                URI api = URI.create("http://127.0.0.1:" + ports[1]);
                await(http, api, server);
                expect(201, status(http, api, "PUT", "/maps/prix/pain", CHIEF));
                expect(200, status(http, api, "GET", "/maps/prix/pain", ALICE));
                expect(403, status(http, api, "PUT", "/maps/prix/pain", ALICE));
                out.println("Alice lit la map prix. Sa modification est refusée (403).");
                expect(401, status(http, api, "GET", "/maps/prix/pain", "Badge inconnu"));
                expect(401, status(http, api, "GET", "/maps/prix/pain", null));
                out.println("Sans badge connu, l’API refuse l’appelant (401).");

                expect(200, status(http, api, "PUT", "/cluster/state?value=ACTIVE", CHIEF));
                expect(403, status(http, api, "PUT", "/cluster/state?value=PASSIVE", ALICE));
                // L’audit est écrit juste après la réponse.
                String lines = Await.value("audit", () -> read(audit));
                Expect.that(
                        lines.contains("badges:chef state.active accepted")
                                && lines.contains("badges:alice state.passive refused"),
                        lines);
                out.println("L’audit nomme les deux personnes, y compris pour le refus.");
            } finally {
                server.kill();
            }

            out.step("La même configuration, mais l’extension manque");
            var without = start(ports[2], ports[3], "badge-absent", audit);
            try {
                URI api = URI.create("http://127.0.0.1:" + ports[3]);
                await(http, api, without);
                expect(401, status(http, api, "GET", "/members", CHIEF));
                expect(200, status(http, api, "GET", "/members", "Bearer " + TOKEN));
                out.println("Le membre fonctionne. Seul le jeton opérateur ouvre encore l’API.");
            } finally {
                without.kill();
            }
        } finally {
            Files.deleteIfExists(audit);
        }
    }

    private static ChildServer start(int port, int httpPort, String extensions, Path audit) throws IOException {
        var env = new HashMap<String, String>();
        env.put("LEGIO_CLUSTER_NAME", "extension-" + UUID.randomUUID());
        env.put("LEGIO_BIND_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PUBLIC_ADDRESS", "127.0.0.1");
        env.put("LEGIO_MULTICAST", "false");
        env.put("LEGIO_PORT", Integer.toString(port));
        env.put("LEGIO_HTTP_PORT", Integer.toString(httpPort));
        env.put("LEGIO_HTTP_TOKEN", TOKEN);
        env.put("LEGIO_EXTENSIONS", extensions);
        env.putAll(Map.of("BADGES", "alice=badge-de-demo-1,chef*=badge-de-demo-2", "BADGES_AUDIT", audit.toString()));
        return ChildServer.start(env);
    }

    private static void await(HttpClient http, URI api, ChildServer server) {
        Await.until("serveur prêt", () -> {
            Expect.that(server.isAlive(), "Serveur arrêté");
            try {
                return status(http, api, "GET", "/health/ready", null) == 200;
            } catch (IOException starting) {
                return false;
            }
        });
    }

    private static int status(HttpClient http, URI api, String method, String path, String authorization)
            throws IOException {
        var request =
                HttpRequest.newBuilder(api.resolve(path)).method(method, HttpRequest.BodyPublishers.ofString("2"));
        if (method.equals("GET")) request.GET();
        if (authorization != null) request.header("Authorization", authorization);
        try {
            return http.send(request.build(), HttpResponse.BodyHandlers.discarding())
                    .statusCode();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    private static void expect(int expected, int actual) {
        Expect.that(actual == expected, "HTTP " + actual + " au lieu de " + expected);
    }

    /** Les deux lignes attendues, ou null tant qu’elles manquent. */
    private static String read(Path audit) {
        try {
            String lines = Files.readString(audit);
            return lines.lines().count() < 2 ? null : lines;
        } catch (IOException e) {
            return null;
        }
    }
}
