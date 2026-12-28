package io.fginc.legio.examples.compute;

import io.fginc.legio.LegioNode;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.DurableBatch;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/**
 * Une clôture est interrompue deux fois. Les trois membres s'arrêtent en plein calcul et la terminent
 * seuls à leur retour. Puis une sauvegarde prise en cours de route la fait repartir sur trois membres
 * sans aucune donnée. Le nettoyage ne touche ni aux résultats ni aux objets encore utiles.
 */
public final class ClosingRecovery {
    private static final int SCENARIOS = 800;
    private static final Batch.Credits CREDITS = new Batch.Credits(4, 4_000_000, 500_000);

    private ClosingRecovery() {}

    public static void main(String[] args) throws Exception {
        Demos.main("batch-recovery");
    }

    /** Un scénario lent, qui note son indice dans un fichier pour compter les calculs refaits. */
    public record Slow(String trace) implements DurableBatch.Function<Long> {
        @Override
        public Long apply(long index, DurableBatch.Sources sources) throws Exception {
            Thread.sleep(5);
            Files.writeString(Path.of(trace), index + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            return index * sources.<String, Long>map("rates").get("EUR");
        }
    }

    public static void run(DemoOutput out) throws Exception {
        Path dir = Files.createTempDirectory("legio-closing-recovery");
        try (var cluster = DemoCluster.withSlots(3)) {
            var nodes = DurableClosing.start(cluster, dir.resolve("site"));
            var node = nodes.getFirst();
            node.<String, Long>memberMap("rates").put("EUR", 3L);
            var batches = DurableBatches.on(node, "closing-objects");
            var code = batches.freezeCode(DurableClosing.jar(dir.resolve("app.jar"), Slow.class));
            var rates = batches.freeze("rates/2026-12-24", "rates");

            out.step("Arrêter les trois membres en plein calcul");
            var first = dir.resolve("first");
            batches.submit(
                    "closing-1", closing(first, code, "closing-results-1").reading(rates));
            Await.until("la moitié des scénarios", () -> computed(first) >= SCENARIOS / 2);
            nodes.forEach(LegioNode::shutdown);
            long before = computed(first);
            out.println("arrêt après " + before + " scénarios calculés");

            out.step("Relancer les membres, sans renvoyer la demande");
            nodes = DurableClosing.start(cluster, dir.resolve("site"));
            node = nodes.getFirst();
            check(node, "closing-1", "closing-results-1");
            long again = computed(first) - SCENARIOS;
            Expect.that(again < before, "les segments validés ne sont pas recalculés");
            out.println("clôture terminée, " + again + " scénarios refaits sur " + SCENARIOS);

            out.step("Sauvegarder pendant une seconde clôture, puis perdre les trois machines");
            batches = DurableBatches.on(node, "closing-objects");
            var second = dir.resolve("second");
            batches.submit(
                    "closing-2", closing(second, code, "closing-results-2").reading(rates));
            Await.until("la moitié des scénarios", () -> computed(second) >= SCENARIOS / 2);
            node.backupMaps(dir.resolve("backup"));
            nodes.forEach(LegioNode::shutdown);

            out.step("Restaurer sur trois membres sans données");
            node = DurableClosing.start(cluster, dir.resolve("new-site")).getFirst();
            node.restoreMaps(dir.resolve("backup"));
            batches = DurableBatches.on(node, "closing-objects");
            var resumed = batches.recover();
            Expect.that(resumed.equals(List.of("closing-2")), "seule la clôture inachevée repart " + resumed);
            check(node, "closing-2", "closing-results-2");
            out.println("clôture reprise depuis la sauvegarde et terminée");

            out.step("Oublier les clôtures finies et nettoyer");
            Expect.that(batches.forget("closing-1") && batches.forget("closing-2"), "clôtures oubliées");
            var deleted = batches.clean(Duration.ofHours(1));
            Expect.that(deleted.isEmpty(), "rien d'utilisé depuis moins d'une heure n'est effacé " + deleted);
            Expect.that(node.memberMap("closing-results-2").size() == SCENARIOS, "les résultats restent");
            out.println("décisions et pages effacées, résultats gardés, objets récents gardés");
        } finally {
            try (Stream<Path> files = Files.walk(dir)) {
                files.sorted(Comparator.reverseOrder())
                        .forEach(path -> path.toFile().delete());
            }
        }
    }

    private static DurableBatch<Long> closing(Path trace, FrozenCode code, String output) {
        return new DurableBatch<>(0, SCENARIOS, new Slow(trace.toString()), code, CREDITS, output);
    }

    private static long computed(Path trace) {
        if (!Files.exists(trace)) return 0;
        try (var lines = Files.lines(trace)) {
            return lines.count();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void check(LegioNode node, String id, String output) {
        Await.until("retour de " + id, () -> node.jobs().status(id) != null);
        DurableClosing.awaitSuccess(node, id);
        var results = node.<Long, Batch.Result<Long>>memberMap(output);
        for (long i = 0; i < SCENARIOS; i++) {
            Expect.that(new Batch.Value<>(i, 3 * i).equals(results.get(i)), "scénario " + i);
        }
    }
}
