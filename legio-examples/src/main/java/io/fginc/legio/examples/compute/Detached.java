package io.fginc.legio.examples.compute;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.JobReceipt;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.LegioNode;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.Map;

/**
 * Un client soumet un calcul, reçoit la confirmation du cluster et s'arrête aussitôt.
 *
 * <p>Deux membres de données tournent dans cette JVM : {@code suivi} peut lire le calcul, {@code
 * exploitation} peut aussi l'annuler. Le client est un membre « lite » dans une JVM à part. Il s'arrête par
 * {@link Runtime#halt}, sans prévenir personne, dès le reçu.
 *
 * <p>À voir :
 * <ol>
 *   <li>le calcul avance encore quand la JVM du client n'existe plus ;</li>
 *   <li>une nouvelle JVM qui rejoue la demande retrouve le même calcul, une autre définition est refusée ;</li>
 *   <li>le total vaut 100, lu depuis un membre qui n'a rien soumis ;</li>
 *   <li>seule une demande explicite et autorisée annule un calcul.</li>
 * </ol>
 */
public final class Detached {

    private static final String PAYMENTS = "paiements";
    private static final String GATES = "feux-verts";
    private static final int CREATED = 0;
    private static final int FOUND = 10;

    private Detached() {}

    public static void main(String[] args) throws Exception {
        Demos.main("detached");
    }

    /** Le client : une JVM qui rejoint le cluster, soumet, et disparaît sur le reçu. */
    public static final class Client {
        private Client() {}

        /** Les trois arguments de {@link DemoCluster#joinFromChildJvm}, puis l'identifiant du calcul. */
        public static void main(String[] args) {
            LegioNode legio = DemoCluster.joinFromChildJvm(args, config -> config.liteMember(true));
            JobReceipt receipt = legio.jobs().submitDetached(args[3], definition(args[3]));
            // Ni fermeture ni départ annoncé : pour le cluster, le client est tombé.
            Runtime.getRuntime().halt(receipt.created() ? CREATED : FOUND);
        }
    }

    /**
     * Le calcul : additionner les paiements, attendre le feu vert de la démo, rendre le total. L'attente
     * garantit que le client est déjà arrêté quand la dernière étape se termine.
     */
    private static JobDefinition definition(String id) {
        return JobDefinition.of(
                        ctx -> ctx.<String, Integer>map(PAYMENTS).values().stream()
                                .mapToInt(Integer::intValue)
                                .sum(),
                        (ctx, total) -> {
                            var gates = ctx.<String, Boolean>map(GATES);
                            while (!gates.containsKey(id)) Thread.sleep(20); // une annulation interrompt ici
                            return total;
                        })
                .readableBy("suivi")
                .controlledBy("exploitation");
    }

    public static void run(DemoOutput out) throws Exception {
        try (var cluster = DemoCluster.withSlots(3)) {
            var follower = cluster.start(0, config -> config.nodeId("suivi"));
            var operations = cluster.start(1, config -> config.nodeId("exploitation"));
            cluster.awaitMembers(2, follower, operations);
            follower.memberMap(PAYMENTS).putAll(Map.of("p1", 10, "p2", 20, "p3", 30, "p4", 40));
            var jobs = follower.jobs();

            out.step("Le client soumet « total », reçoit la confirmation et s’arrête");
            Expect.that(cluster.runInChildJvm(2, Client.class, "total") == CREATED, "le client a reçu la confirmation");
            Await.until("première étape", () -> jobs.status("total").completedSteps() == 1);
            var status = jobs.status("total");
            Expect.that(!status.state().equals(State.SUCCEEDED), "le client est parti avant la fin du calcul");
            out.println("JVM du client arrêtée. Suivi depuis un autre membre : " + status.completedSteps()
                    + " étape sur " + status.steps());

            out.step("Reçu perdu : une nouvelle JVM rejoue la même demande");
            Expect.that(cluster.runInChildJvm(2, Client.class, "total") == FOUND, "la demande retrouve le même calcul");
            out.println("Le calcul existant est retrouvé, rien n’est relancé");
            try {
                operations.jobs().submitDetached("total", JobDefinition.of(ctx -> 0));
                throw new IllegalStateException("Demo expectation failed: une autre définition est refusée");
            } catch (JobRefusedException refused) {
                Expect.that(refused.reason() == JobRefusedException.Reason.CONFLICT, "le refus est un conflit");
                out.println("Même identifiant, autre définition : " + refused.reason());
            }

            out.step("Le calcul se termine sans son client");
            follower.memberMap(GATES).put("total", true);
            Await.until("calcul terminé", () -> jobs.status("total").state() == State.SUCCEEDED);
            Expect.that(jobs.result("total").equals(100), "le total des paiements vaut 100");
            out.println("Total : " + jobs.result("total"));

            out.step("Annuler demande un droit");
            Expect.that(cluster.runInChildJvm(2, Client.class, "essai") == CREATED, "second calcul accepté");
            try {
                jobs.cancel("essai");
                throw new IllegalStateException("Demo expectation failed: un lecteur ne peut pas annuler");
            } catch (SecurityException denied) {
                out.println("« suivi » peut lire, pas annuler");
            }
            Expect.that(operations.jobs().cancel("essai"), "un contrôleur annule");
            Expect.that(jobs.status("essai").state() == State.CANCELLED, "l’annulation reste visible");
            out.println("« exploitation » annule : " + jobs.status("essai").state());
        }
    }
}
