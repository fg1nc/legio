package io.fginc.legio.examples.workflow;

import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.Topology;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.examples.web.WebConsole;
import io.fginc.legio.server.HttpApi;
import io.fginc.legio.workflow.WorkflowStatus;
import io.fginc.legio.workflow.Workflows;
import io.fginc.legio.workflow.yaml.WorkflowFile;
import io.fginc.legio.workflow.yaml.WorkflowFileException;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Un workflow décrit dans un fichier YAML, sans écrire de Java : lire un CSV, garder les grosses ventes, les
 * additionner par ville, écrire le résultat. Une faute dans le fichier est signalée avec sa ligne, avant tout calcul.
 *
 * <p>{@code ./gradlew demo -Pdemo=workflow-yaml -Pfile=mon.yaml -Pvalues=day=2026-12-31} lance votre fichier. Ses
 * chemins partent du répertoire où il se trouve. Avec {@code -Pserve=600}, ses pages restent ouvertes 600 secondes.
 */
public final class SalesFile {
    private static final String OBJECTS = "sales-objects";
    /** Le répertoire des fichiers, le même pour les trois membres : la démo tient sur un poste. */
    private static final String FILES = "legio.workflow.files";

    private static final int SALES = 20_000;
    private static final List<String> CITIES =
            List.of("Valbrume", "Port-Lierre", "Clairegrève", "Montfalu", "Ormesquin", "Rivaude", "Tremblefosse");
    private static final List<String> SELLERS =
            List.of("Adèle", "Bastien", "Chadi", "Dounia", "Edgar", "Fatou", "Gwenaël", "Hoa", "Inès");

    private SalesFile() {}

    public static void main(String[] args) throws Exception {
        Demos.main("workflow-yaml");
    }

    public static void run(DemoOutput out) throws Exception {
        String own = System.getProperty("legio.examples.file");
        WorkflowFile file = null;
        if (own != null) {
            try {
                file = WorkflowFile.read(Path.of(own));
                file.check(values());
            } catch (WorkflowFileException refused) {
                out.step("À corriger dans " + own);
                refused.problems().forEach(out::println);
                return;
            }
        }
        Path dir = Files.createTempDirectory("legio-sales-file");
        String before = System.getProperty(FILES);
        try (var cluster = DemoCluster.withSlots(3)) {
            if (file != null) {
                String files = Path.of(own).toAbsolutePath().getParent().toString();
                System.setProperty(FILES, files);
                var node = start(cluster, dir);
                String id = execute(out, node, file, values());
                out.println("Les fichiers écrits sont sous " + files);
                serve(out, node, id);
                return;
            }
            Path files = Files.createDirectories(dir.resolve("files"));
            System.setProperty(FILES, files.toString());
            var node = start(cluster, dir);
            serve(out, node, example(out, node, files));
        } finally {
            if (before == null) System.clearProperty(FILES);
            else System.setProperty(FILES, before);
            delete(dir);
        }
    }

    private static String example(DemoOutput out, LegioNode node, Path files) throws Exception {
        var expected = sales(files.resolve("ventes/2026-12-31.csv"));
        String text;
        try (var in = SalesFile.class.getResourceAsStream("/workflows/ventes.yaml")) {
            text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        out.step("Le fichier");
        out.println(text.strip());

        out.step("Vérifier un fichier avec deux fautes");
        try {
            WorkflowFile.parse(text.replace("montant >", "montnat >").replace("CsvWriter", "CsvWritter"))
                    .check(Map.of("day", "2026-12-31"));
            throw new AssertionError("Les fautes n'ont pas été vues");
        } catch (WorkflowFileException refused) {
            refused.problems().forEach(out::println);
        }

        String id = execute(out, node, WorkflowFile.parse(text), Map.of("day", "2026-12-31"));

        out.step("Le rapport");
        var lines = Files.readAllLines(files.resolve("rapports/2026-12-31/part-00000.csv"));
        lines.forEach(out::println);
        Expect.that(lines.removeFirst().equals("ville,montant,ventes"), "les colonnes du fichier");
        Expect.that(lines.stream().sorted().toList().equals(expected), "les totaux du calcul séquentiel");
        return id;
    }

    /** Rend l'identifiant du workflow, réussi. */
    private static String execute(DemoOutput out, LegioNode node, WorkflowFile file, Map<String, String> values)
            throws Exception {
        out.step("Lancer le fichier sur trois membres");
        var workflow = file.workflow(DurableBatches.on(node, OBJECTS), values);
        var workflows = Workflows.on(node, OBJECTS);
        workflows.submit(workflow);
        Await.until(
                "la fin du workflow",
                () -> workflows.status(workflow.id()).state().terminal());
        var status = workflows.status(workflow.id());
        for (var step : status.steps()) {
            out.println(step.name() + "  " + step.state() + (step.error() == null ? "" : "  " + step.error()));
        }
        if (status.state() != WorkflowStatus.State.SUCCEEDED)
            serve(out, node, workflow.id()); // les pages disent pourquoi
        Expect.that(status.state() == WorkflowStatus.State.SUCCEEDED, "workflow réussi " + status);
        return workflow.id();
    }

    /** Garde les pages web ouvertes avec {@code -Pserve=600}, en secondes. */
    private static void serve(DemoOutput out, LegioNode node, String workflow) throws Exception {
        long seconds = Long.getLong(WebConsole.SERVE_PROPERTY, 0);
        if (seconds <= 0) return;
        try (var api = HttpApi.local(node)) {
            out.step("Voir le workflow dans le navigateur, pendant " + seconds + " s ou jusqu'à Ctrl+C");
            out.println("http://127.0.0.1:" + api.port() + "/#workflows/" + workflow);
            Thread.sleep(Duration.ofSeconds(seconds));
        }
    }

    /** Les valeurs de {@code -Pvalues=day=2026-12-31,seuil=50}. */
    private static Map<String, String> values() {
        var values = new TreeMap<String, String>();
        for (String pair : System.getProperty("legio.examples.values", "").split(",")) {
            if (pair.isBlank()) continue;
            int equal = pair.indexOf('=');
            Expect.that(equal > 0, "une valeur s'écrit nom=valeur, pas " + pair);
            values.put(pair.substring(0, equal).strip(), pair.substring(equal + 1));
        }
        return values;
    }

    /** Écrit les ventes, et rend le rapport attendu, calculé dans un seul thread. */
    private static List<String> sales(Path file) throws IOException {
        var random = new SplittableRandom(31);
        var amounts = new TreeMap<String, BigDecimal>();
        var counts = new TreeMap<String, Integer>();
        var lines = new ArrayList<>(List.of("vendeur,ville,montant"));
        for (int i = 0; i < SALES; i++) {
            String city = CITIES.get(Math.min(random.nextInt(7), random.nextInt(7))); // des villes inégales
            var amount = BigDecimal.valueOf(random.nextInt(450, 9_000) * (long) random.nextInt(1, 5), 2);
            lines.add(SELLERS.get(random.nextInt(9)) + "," + city + "," + amount);
            if (amount.compareTo(BigDecimal.valueOf(100)) <= 0) continue;
            amounts.merge(city, amount, BigDecimal::add);
            counts.merge(city, 1, Integer::sum);
        }
        Files.createDirectories(file.getParent());
        Files.write(file, lines);
        return amounts.keySet().stream()
                .map(city -> city + "," + amounts.get(city) + "," + counts.get(city))
                .toList();
    }

    private static LegioNode start(DemoCluster cluster, Path dir) {
        var nodes = new ArrayList<LegioNode>();
        for (int i = 0; i < 3; i++) {
            String id = "ABC".substring(i, i + 1);
            nodes.add(cluster.start(
                    i,
                    config -> config.nodeId(id)
                            .partitionCount(13)
                            .cpVoters("A", "B", "C")
                            .service(Workflows.COORDINATION)
                            .service(Datasets.SERVICE)
                            .persistIdentity(true)
                            .dataDir(dir.resolve(id))
                            .topology(Topology.of("", "machine-" + id))
                            .persistentMaps(OBJECTS + "*")
                            .persistenceSync(PersistenceSync.ALWAYS)));
        }
        cluster.awaitMembers(3, nodes.toArray(LegioNode[]::new));
        DemoCluster.awaitRedundancy(nodes.getFirst(), Redundancy.SAFE);
        return nodes.getFirst();
    }

    private static void delete(Path dir) throws IOException {
        try (Stream<Path> files = Files.walk(dir)) {
            files.sorted(Comparator.reverseOrder())
                    .forEach(path -> path.toFile().delete());
        }
    }
}
