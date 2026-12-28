package io.fginc.legio.examples.client;

import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.server.HttpApi;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/** Écrit sur un serveur, relit sur l'autre sans SDK et vérifie le dernier saut de ligne. */
public final class ProtocolDemo {
    private ProtocolDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("client-v1");
    }

    public static void run(DemoOutput out) throws Exception {
        out.step("Protocole HTTP v1 sur deux membres");
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            // Chaque clé est un segment UTF-8. Le slash de la clé devient %2F.
            String path = "/v1/maps/cities/entries/Paris%2F13";
            String value = "Bibliothèque\n";
            try (var first = HttpApi.local(a);
                    var second = HttpApi.local(b);
                    var client = HttpClient.newHttpClient()) {
                var put = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + first.port() + path))
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "text/plain; charset=utf-8")
                        .PUT(HttpRequest.BodyPublishers.ofString(value))
                        .build();
                Expect.that(
                        client.send(put, HttpResponse.BodyHandlers.discarding()).statusCode() == 201, "Écriture v1");
                var get = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + second.port() + path))
                        .timeout(Duration.ofSeconds(10))
                        .build();
                var result = client.send(get, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                Expect.that(result.statusCode() == 200 && result.body().equals(value), "Contenu UTF-8 exact");
                out.println("Paris/13 retrouvé sur le deuxième membre, saut de ligne conservé.");
            }
        }
    }
}
