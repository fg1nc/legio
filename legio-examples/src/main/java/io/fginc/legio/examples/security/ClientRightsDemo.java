package io.fginc.legio.examples.security;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.examples.*;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.server.HttpApi;
import java.net.URI;

/** Deux clients HTTP partagent les prix. Seul le vendeur peut les modifier. */
public final class ClientRightsDemo {
    private ClientRightsDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("client-rights");
    }

    public static void run(DemoOutput out) throws Exception {
        out.step("Deux identités sur la même API HTTP");
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0);
            var b = cluster.start(1);
            cluster.awaitMembers(2, a, b);
            // Jetons de démonstration sur la boucle locale uniquement.
            try (var api =
                    HttpApi.local(a, "vendeur:demo-seller-token-a:rw=prix\nlecteur:demo-reader-token-b:read=prix")) {
                URI uri = URI.create("http://127.0.0.1:" + api.port());
                try (var seller = Nuntius.connect(uri, "demo-seller-token-a");
                        var reader = Nuntius.connect(uri, "demo-reader-token-b")) {
                    seller.map("prix").put("pain", "2");
                    Expect.that("2".equals(reader.map("prix").get("pain")), "Prix accessible");
                    out.println("Lecture autorisée : 2");
                    // Le serveur refuse avant toute mutation. Le second membre voit encore 2.
                    try {
                        reader.map("prix").put("pain", "10");
                        throw new IllegalStateException("Modification inattendue");
                    } catch (LegioException e) {
                        if (!e.getMessage().startsWith("Legio HTTP 403:")) throw e;
                        out.println("Modification refusée (403)");
                    }
                    Expect.that("2".equals(b.map("prix").get("pain")), "Prix inchangé");
                }
            }
        }
    }
}
