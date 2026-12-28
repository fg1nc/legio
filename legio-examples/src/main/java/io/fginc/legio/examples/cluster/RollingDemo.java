package io.fginc.legio.examples.cluster;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.server.HttpApi;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Attendre SAFE avant le prochain arrêt. Run with {@code ./gradlew :legio-examples:run -Pdemo=rolling}. */
public final class RollingDemo {
    private RollingDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("rolling");
    }

    public static void run(DemoOutput out) throws Exception {

        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode a = cluster.start(0);
            LegioNode b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            // Query the same HTTP handler as the StatefulSet.
            try (var api = HttpApi.local(a)) {
                var client = HttpClient.newHttpClient();
                var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + "/health/safe/1"))
                        .timeout(Duration.ofSeconds(4))
                        .build();
                DemoCluster.awaitRedundancy(a, Redundancy.SAFE);
                b.shutdown();
                cluster.awaitMembers(1, a);
                Expect.that(
                        client.send(request, HttpResponse.BodyHandlers.ofString())
                                        .statusCode()
                                == 503,
                        "missing backup blocks restart");
                out.step("503 while a backup is missing");
                LegioNode back = cluster.start(1);
                cluster.awaitMembers(2, a, back);
                DemoCluster.awaitRedundancy(a, Redundancy.SAFE);
                Expect.that(
                        client.send(request, HttpResponse.BodyHandlers.ofString())
                                        .statusCode()
                                == 200,
                        "all copies active");
                out.step("200 SAFE, next restart allowed");
            }
        }
    }
}
