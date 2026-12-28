package io.fginc.legio.examples.compute;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Mandatum;
import io.fginc.legio.PartitionMapper;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.Map;

/**
 * Deux membres de données additionnent les paiements positifs en centimes. Une JVM cliente soumet
 * le calcul et s'arrête sur le reçu. On attend sa disparition avant de commencer l’agrégation.
 * Un membre autorisé compare le résultat publié au total séquentiel des mêmes entrées.
 */
public final class DetachedPayments {
    private static final String MAP = "payments";
    private static final String JOB = "closing";
    private static final String READER = "reader";

    private DetachedPayments() {}

    public static void main(String[] args) throws Exception {
        Demos.main("payments");
    }

    /** Le client lite n’héberge ni les paiements ni la réduction. */
    public static final class Client {
        private Client() {}

        public static void main(String[] args) {
            LegioNode client = DemoCluster.joinFromChildJvm(args, config -> config.liteMember(true));
            PartitionMapper<String, Long, Long> subtotal = entries -> entries.mapToLong(Map.Entry::getValue)
                    .filter(cents -> cents > 0)
                    .sum();
            var total = Mandatum.aggregate(MAP, subtotal, Math::addExact);

            // Synchronisation propre à la démo, dont les JVM tournent sur la même machine.
            long pid = ProcessHandle.current().pid();
            var definition = JobDefinition.of(ctx -> {
                        Await.until(
                                "arrêt de la JVM cliente",
                                () -> ProcessHandle.of(pid).isEmpty());
                        return total.call(ctx);
                    })
                    .readableBy(READER);
            var receipt = client.jobs().submitDetached(JOB, definition);
            Runtime.getRuntime().halt(receipt.created() ? 0 : 1);
        }
    }

    public static void run(DemoOutput out) throws Exception {
        try (var cluster = DemoCluster.withSlots(3)) {
            var reader = cluster.start(0, c -> c.nodeId(READER).taskConcurrency(1));
            var peer = cluster.start(1, c -> c.taskConcurrency(1));
            cluster.awaitMembers(2, reader, peer);
            out.step("Charger quatre paiements, dont un remboursement");
            Map<String, Long> payments = Map.of("a", 1250L, "b", -300L, "c", 750L, "d", 42L);
            reader.<String, Long>memberMap(MAP).putAll(payments);
            long expected = payments.values().stream()
                    .mapToLong(Long::longValue)
                    .filter(n -> n > 0)
                    .sum();

            out.step("Soumettre le calcul et arrêter la JVM cliente dès le reçu");
            Expect.that(cluster.runInChildJvm(2, Client.class) == 0, "nouveau calcul accepté");
            cluster.awaitMembers(2, reader, peer);
            out.step("Retrouver le résultat par identifiant depuis le membre lecteur");
            var jobs = reader.jobs();
            Await.until("fin du calcul", () -> switch (jobs.status(JOB).state()) {
                case WAITING, RUNNING -> false;
                default -> true;
            });
            Expect.that(jobs.status(JOB).state() == State.SUCCEEDED, "calcul réussi " + jobs.status(JOB));
            Object actual = jobs.result(JOB);
            out.println("Total distribué en centimes = " + actual + ", référence séquentielle = " + expected);
            Expect.that(Long.valueOf(expected).equals(actual), "montants identiques au centime");
        }
    }
}
