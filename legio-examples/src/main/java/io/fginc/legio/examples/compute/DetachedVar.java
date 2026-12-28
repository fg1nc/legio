package io.fginc.legio.examples.compute;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.Mandatum;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.examples.compute.VarDemo.PnlVector;
import io.fginc.legio.examples.compute.VarDemo.Position;
import io.fginc.legio.examples.compute.VarDemo.PositionKey;
import io.fginc.legio.examples.compute.VarDemo.Risk;
import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Même portefeuille et mêmes scénarios que {@link VarDemo}. La JVM du soir quitte dès le reçu.
 * Le cluster additionne les vecteurs de profits et pertes et publie uniquement les indicateurs
 * et les noms des portefeuilles. Une nouvelle JVM vérifie le rapport le matin.
 */
public final class DetachedVar {
    private static final String JOB = "var-cloture";
    private static final String POSITIONS = "positions";
    private static final String DEPARTURE = "depart";
    private static final String READER = "matin";
    private static final String OBSERVER = "suivi";

    private DetachedVar() {}

    public static void main(String[] args) throws Exception {
        Demos.main("var-detached");
    }

    record Contribution(Set<String> portfolios, PnlVector pnl) {
        static Contribution revalue(Stream<Map.Entry<PositionKey, Position>> entries) {
            var book = entries.toList();
            if (book.isEmpty()) return null;
            // Avec cette graine et ces clés d’affinité, chaque partition occupée contient un portefeuille.
            String name = book.getFirst().getKey().portfolio();
            Expect.that(
                    book.size() == VarDemo.POSITIONS_PER_PORTFOLIO
                            && book.stream()
                                    .allMatch(e -> e.getKey().portfolio().equals(name)),
                    "portefeuille complet " + name);
            return new Contribution(Set.of(name), PnlVector.of(book.stream().map(Map.Entry::getValue), true));
        }

        Contribution plus(Contribution other) {
            var merged = new HashSet<>(portfolios);
            for (String name : other.portfolios) {
                Expect.that(merged.add(name), "contribution unique de " + name);
            }
            return new Contribution(merged, pnl.plus(other.pnl));
        }
    }

    record Report(Set<String> portfolios, Risk risk) {}

    /** Le reçu est la dernière opération de la JVM du soir. */
    public static final class Evening {
        private Evening() {}

        public static void main(String[] args) {
            var client = DemoCluster.joinFromChildJvm(
                    args, cfg -> cfg.liteMember(true).nodeId("soir"));
            var aggregate = Mandatum.aggregate(POSITIONS, Contribution::revalue, Contribution::plus);
            var definition = JobDefinition.of(ctx -> {
                        // La démo n’ouvre cette barrière qu’après avoir constaté la fin du processus.
                        var departures = ctx.map(DEPARTURE);
                        Await.until("arrêt de la JVM du soir", () -> departures.containsKey(JOB));
                        Contribution total = aggregate.call(ctx);
                        return new Report(
                                total.portfolios(), VarDemo.risk(total.pnl().cents()));
                    })
                    .readableBy(READER, OBSERVER)
                    .retainResultFor(Duration.ofHours(24));
            var receipt = client.jobs().submitDetached(JOB, definition);
            Runtime.getRuntime().halt(receipt.created() ? 0 : 1);
        }
    }

    /** Le client du matin retrouve le rapport par identifiant et compare les deux montants de référence. */
    public static final class Morning {
        private Morning() {}

        public static void main(String[] args) {
            try (var client = DemoCluster.joinFromChildJvm(
                    args, cfg -> cfg.liteMember(true).nodeId(READER))) {
                var report = (Report) client.jobs().result(JOB);
                Expect.that(
                        report.portfolios().size() == VarDemo.PORTFOLIOS
                                && IntStream.range(0, VarDemo.PORTFOLIOS)
                                        .allMatch(p -> report.portfolios().contains("PF-" + p)),
                        "tous les portefeuilles de la clôture");
                var reference = new Risk(Long.parseLong(args[3]), Long.parseLong(args[4]));
                Expect.that(reference.equals(report.risk()), "référence " + reference + ", rapport " + report.risk());
            }
        }
    }

    public static void run(DemoOutput out) throws Exception {
        try (var cluster = DemoCluster.withSlots(5)) {
            var observer = cluster.start(0, cfg -> cfg.nodeId(OBSERVER));
            var second = cluster.start(1);
            var third = cluster.start(2);
            cluster.awaitMembers(3, observer, second, third);

            out.step("Charger 10 000 positions sur trois membres de données pour 4 000 scénarios");
            var book = VarDemo.portfolio();
            observer.<PositionKey, Position>memberMap(POSITIONS).putAll(book);

            out.step("Soumettre le calcul et arrêter la JVM du soir dès le reçu");
            Expect.that(cluster.runInChildJvm(3, Evening.class) == 0, "réception du reçu");
            out.step("JVM du soir arrêtée. Autoriser la réduction et calculer la référence séquentielle");
            observer.memberMap(DEPARTURE).put(JOB, true);
            Risk reference =
                    VarDemo.risk(PnlVector.of(book.values().stream(), false).cents());
            var status = Await.value("publication du rapport", () -> {
                var current = observer.jobs().status(JOB);
                return switch (current.state()) {
                    case WAITING, RUNNING -> null;
                    default -> current;
                };
            });
            Expect.that(status.state() == State.SUCCEEDED, "publication du rapport " + status);

            out.step("Relire le rapport " + JOB + " dans une nouvelle JVM autorisée");
            int exit = cluster.runInChildJvm(
                    4, Morning.class, Long.toString(reference.varCents()), Long.toString(reference.esCents()));
            Expect.that(exit == 0, "vérification par la JVM du matin");
            out.printf(
                    "25 portefeuilles comptés une fois chacun. VaR 99 %% = %.2f, ES 97,5 %% = %.2f, identiques au centime.",
                    reference.varCents() / 100.0, reference.esCents() / 100.0);
        }
    }
}
