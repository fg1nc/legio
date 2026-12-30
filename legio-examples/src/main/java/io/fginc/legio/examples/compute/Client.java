package io.fginc.legio.examples.compute;

import io.fginc.legio.MemberMap;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.CounterSession;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioMap;
import io.fginc.legio.api.LegioQueue;
import io.fginc.legio.api.LegioSet;
import io.fginc.legio.api.StaleReplicaException;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.server.HttpApi;
import java.net.URI;
import java.time.Duration;

/** Le client HTTP partage une map sans devenir le troisième membre. */
public final class Client {
    public static void main(String[] args) throws Exception {
        Demos.main("nuntius");
    }

    /** Ce code ne connaît que le contrat commun : un membre et un client HTTP le font tourner tel quel. */
    static boolean reserver(Legio legio, int place, String qui) {
        LegioMap<Integer, String> places = legio.map("places", Codec.INTEGER, Codec.TEXT);
        return places.putIfAbsent(place, qui, Duration.ofMinutes(5));
    }

    /** Prend un travail de la file et le note comme fait. Rend null si rien n'arrive en cinq secondes. */
    static Integer traiter(Legio legio) throws Exception {
        LegioQueue<Integer> travaux = legio.queue("travaux", 1, Codec.INTEGER);
        LegioSet<Integer> faits = legio.crdtSet("faits", Codec.INTEGER);
        Integer travail = travaux.poll(Duration.ofSeconds(5));
        if (travail != null) faits.add(travail);
        return travail;
    }

    /** Compte une vente et relit le total. Il contient cette vente, même si le client a changé de serveur. */
    static long vendre(Legio legio, long quantite) throws Exception {
        CounterSession ventes = legio.counter("ventes").session();
        ventes.addAndGet(quantite);
        try {
            return ventes.get();
        } catch (StaleReplicaException enRetard) {
            ventes.restart(); // accepte la copie telle qu'elle est, sans changer le total
            return ventes.get();
        }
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

                out.step("Le même code sur un membre et sur un client");
                Expect.that(reserver(client, 12, "Ada"), "La place est libre");
                Expect.that(!reserver(b, 12, "Grace"), "La place est déjà prise");
                MemberMap<Integer, String> surA = a.map("places", Codec.INTEGER, Codec.TEXT);
                out.println("Place 12 : " + surA.get(12) + ", gardée par "
                        + surA.ownerOf(12).orElseThrow().address());

                out.step("Une file partagée entre un client et un membre");
                var travaux = client.queue("travaux", 1, Codec.INTEGER);
                Expect.that(travaux.offer(42, Duration.ofSeconds(5)), "La file a une place");
                Expect.that(!travaux.offer(43, Duration.ofMillis(100)), "La file est pleine");
                Expect.that(traiter(b) == 42, "Le membre prend le travail du client");
                Expect.that(b.crdtSet("faits", Codec.INTEGER).contains(42), "Le membre a noté le travail");
                out.println("Travail 42 : déposé par le client, fait par le membre");

                out.step("Un compteur qui relit ses propres écritures");
                Expect.that(vendre(client, 5) == 5, "La session relit sa vente");
                out.println("Ventes : " + client.counter("ventes").getAndAdd(2) + " avant la suivante");
            }
        }
    }
}
