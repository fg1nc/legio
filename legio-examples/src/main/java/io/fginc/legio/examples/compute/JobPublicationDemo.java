package io.fginc.legio.examples.compute;

import io.fginc.legio.ClusterJobs.MapOutput;
import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.time.Duration;

/** Deux JVM clientes successives, l’une pour soumettre le soir, l’autre pour lire le matin. */
public final class JobPublicationDemo {
    private static final String JOB = "cloture-42";
    private static final String OUTPUT = "rapport-42";
    private static final int ROWS = 100;
    private static final int WIDTH = 4096;

    private JobPublicationDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("publication");
    }

    /** Le client du soir disparaît avant que le cluster ne termine la rédaction du rapport. */
    public static final class Evening {
        private Evening() {}

        public static void main(String[] args) {
            try (var client = DemoCluster.joinFromChildJvm(
                    args, cfg -> cfg.liteMember(true).nodeId("soir"))) {
                var job = JobDefinition.of(ctx -> {
                            while (!ctx.map("depart").containsKey(JOB)) Thread.sleep(20);
                            var rows = ctx.<Integer, String>map(OUTPUT);
                            for (int i = 0; i < ROWS; i++) rows.put(i, "x".repeat(WIDTH));
                            return new MapOutput(OUTPUT, ROWS);
                        })
                        .retainResultFor(Duration.ofHours(16))
                        .readableBy("matin", "suivi");
                Expect.that(client.jobs().submitDetached(JOB, job).created(), "reçu du soir");
            }
        }
    }

    /** L’identifiant suffit au lecteur déjà autorisé pour retrouver le rapport et ouvrir une seule ligne. */
    public static final class Morning {
        private Morning() {}

        public static void main(String[] args) {
            try (var client = DemoCluster.joinFromChildJvm(
                    args, cfg -> cfg.liteMember(true).nodeId("matin"))) {
                MapOutput report = (MapOutput) client.jobs().result(JOB);
                Expect.that(report.equals(new MapOutput(OUTPUT, ROWS)), "référence publiée");
                String first = client.<Integer, String>memberMap(report.name()).get(0);
                Expect.that("x".repeat(WIDTH).equals(first), "première ligne du rapport");
            }
        }
    }

    public static void run(DemoOutput out) throws Exception {
        try (var cluster = DemoCluster.withSlots(4)) {
            var observer = cluster.start(0, cfg -> cfg.nodeId("suivi"));
            var other = cluster.start(1, cfg -> cfg.nodeId("autre"));
            cluster.awaitMembers(2, observer, other);

            out.step("Le client du soir soumet le calcul et quitte sa JVM");
            Expect.that(cluster.runInChildJvm(2, Evening.class) == 0, "client du soir");
            observer.memberMap("depart").put(JOB, true);
            Await.until("rapport publié", () -> observer.jobs().status(JOB).state() == State.SUCCEEDED);
            out.println(
                    "Le rapport de 400 Kio reste dans la map rapport-42. Sa référence est disponible pendant 16 h.");

            out.step("Un membre sans droit de lecture demande la référence");
            try {
                other.jobs().result(JOB);
                throw new AssertionError("lecture non autorisée");
            } catch (SecurityException denied) {
                out.println("Lecture refusée sur le membre autre.");
            }

            out.step("Une nouvelle JVM autorisée retrouve le rapport par identifiant");
            Expect.that(cluster.runInChildJvm(3, Morning.class) == 0, "client du matin");
            out.println("Le client du matin a vérifié la référence et lu une seule des 100 lignes.");
        }
    }
}
