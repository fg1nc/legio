package io.fginc.legio.examples.compute;

import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.server.HttpApi;
import java.net.URI;

/** Le client HTTP partage une map sans devenir le troisième membre. */
public final class Client {
    public static void main(String[] args) throws Exception {
        Demos.main("nuntius");
    }

    public static void run(DemoOutput out) throws Exception {
        out.step("Client HTTP hors du cluster");
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            try (var api = HttpApi.local(a);
                    var client = Nuntius.connect(URI.create("http://127.0.0.1:" + api.port()))) {
                String key = "été + /?";
                client.map("cities").put(key, "Paris");
                Expect.that("Paris".equals(b.map("cities").get(key)), "Client HTTP hors du cluster");
                Expect.that(
                        a.members().size() == 2 && client.map("cities").get(key).equals("Paris"),
                        "Client HTTP hors du cluster");
                client.map("cities").put(key, "Paris\n");
                Expect.that(client.map("cities").get(key).equals("Paris\n"), "Client HTTP hors du cluster");
                out.println("Nuntius : " + client.map("cities").remove(key));
                Expect.that(client.map("cities").get(key) == null, "Client HTTP hors du cluster");
            }
        }
    }
}
