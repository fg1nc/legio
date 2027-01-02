package io.fginc.legio.examples.workflow;

import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.Topology;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.SimulationSeed;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.KeyedDataset;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.workflow.BatchInputs;
import io.fginc.legio.workflow.BatchTask;
import io.fginc.legio.workflow.DatasetInputs;
import io.fginc.legio.workflow.DatasetTask;
import io.fginc.legio.workflow.ExportTask;
import io.fginc.legio.workflow.Output;
import io.fginc.legio.workflow.Workflow;
import io.fginc.legio.workflow.WorkflowStatus;
import io.fginc.legio.workflow.Workflows;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

/**
 * Un transporteur imaginaire simule les colis en retard de ses 600 tournées (batch), les totalise par dépôt
 * (dataset) puis écrit le rapport dans une table (export). Les trois membres s'arrêtent pendant la simulation et
 * terminent seuls à leur retour. Le workflow est ensuite effacé et soumis à nouveau : tout est recalculé, et la
 * table garde ses lignes une seule fois.
 */
public final class ParcelWorkflow {
    private static final String ID = "late-parcels-2026-12-24";
    private static final int ROUTES = 600;
    private static final List<String> DEPOTS = List.of(
            "Valbrume", "Port-Lierre", "Clairegrève", "Montfalu", "Ormesquin", "Rivaude", "Tremblefosse", "Belourse");
    private static final List<String> VEHICLES = List.of("vélo-cargo", "camionnette", "fourgon");
    private static final Batch.Credits CREDITS = new Batch.Credits(4, 4_000_000, 500_000);

    private ParcelWorkflow() {}

    public static void main(String[] args) throws Exception {
        Demos.main("workflow");
    }

    /** Une tournée d'un jour. */
    public record Route(String depot, String vehicle, int parcels, int kilometres) implements Serializable {}

    /** Étape Batch, un appel par tournée : la graine dépend de l'indice, pour rendre toujours le même résultat. */
    public record Simulate(long seed, String trace, Output<Long, Route> routes) implements BatchTask<Integer> {
        @Override
        public Integer apply(long index, BatchInputs in) throws Exception {
            Thread.sleep(5);
            // Compte les appels, pour montrer ce qu'un arrêt fait refaire.
            Files.writeString(Path.of(trace), index + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            return late(seed, index, in.map(routes).get(index));
        }

        /** Colis en retard d'une tournée : chacun a une chance qui croît avec la distance et dépend du véhicule. */
        static int late(long seed, long index, Route route) {
            var random = new SplittableRandom(new SimulationSeed(seed).forIndex(index));
            double risk = 0.01 + route.kilometres() / (route.vehicle().equals("vélo-cargo") ? 400.0 : 1_500.0);
            int late = 0;
            for (int parcel = 0; parcel < route.parcels(); parcel++) if (random.nextDouble() < risk) late++;
            return late;
        }
    }

    /** Étape Dataset : les sorties de deux étapes, rapprochées par numéro de tournée puis totalisées par dépôt. */
    public record ByDepot(Output<Long, Route> routes, Output<Long, Integer> late)
            implements DatasetTask<String, Total> {
        @Override
        public KeyedDataset<String, Total> plan(DatasetInputs in) {
            return in.dataset(routes)
                    .join(in.dataset(late))
                    .values()
                    .toKeyed(
                            pair -> pair.left().depot(),
                            pair -> new Total(1, pair.left().parcels(), pair.right()))
                    .reduceByKey(Total::plus);
        }
    }

    public record Total(int routes, int parcels, int late) implements Serializable {
        Total plus(Total other) {
            return new Total(routes + other.routes, parcels + other.parcels, late + other.late);
        }
    }

    /** Étape d'export : une ligne par dépôt. */
    public record Report(Output<String, Total> totals) implements ExportTask {
        @Override
        public Dataset<Row> rows(DatasetInputs in) {
            return in.dataset(totals).entries().map(line -> {
                var total = line.getValue();
                return Row.of(
                        List.of("depot", "routes", "parcels", "late"),
                        line.getKey(),
                        total.routes(),
                        total.parcels(),
                        total.late());
            });
        }
    }

    public static void run(DemoOutput out) throws Exception {
        Path dir = Files.createTempDirectory("legio-parcel-workflow");
        Path trace = dir.resolve("trace");
        try (var database = ParcelDatabase.connect(); // la base en mémoire vit tant que cette connexion est ouverte
                var cluster = DemoCluster.withSlots(3)) {
            try (var statement = database.createStatement()) {
                statement.execute("CREATE TABLE " + ParcelDatabase.TABLE
                        + " (depot VARCHAR(40), routes INT, parcels INT, late INT)");
            }
            var nodes = start(cluster, dir);
            var node = nodes.getFirst();
            var routes = routes();
            node.<Long, Route>memberMap("routes").putAll(routes);
            var expected = expected(routes);

            out.step("Figer le code et les tournées, puis décrire les trois étapes");
            var batches = DurableBatches.on(node, "parcel-objects");
            var code = batches.freezeCode(jar(dir.resolve("app.jar")));
            var workflow = workflow(code, batches, trace);
            workflow.steps()
                    .forEach(step ->
                            out.println(step.name() + "  clé " + step.key().substring(0, 12)));

            out.step("Soumettre, puis arrêter les trois membres pendant la simulation");
            Workflows.on(node, "parcel-objects").submit(workflow);
            Await.until("la moitié des tournées", () -> calls(trace) >= ROUTES / 2);
            nodes.forEach(LegioNode::shutdown);
            long before = calls(trace);
            Expect.that(rows(database).isEmpty(), "rien n'est exporté avant la fin");
            out.println("arrêt après " + before + " tournées simulées sur " + ROUTES);

            out.step("Relancer les membres, sans rien renvoyer");
            node = start(cluster, dir).getFirst();
            var status = finished(node);
            long again = calls(trace) - ROUTES;
            Expect.that(again < before, "les segments validés ne sont pas recalculés");
            show(out, status);
            out.println(again + " tournées simulées deux fois");
            Expect.that(rows(database).equals(expected), "le rapport est celui du calcul séquentiel");
            rows(database).forEach(out::println);

            out.step("Effacer le workflow, puis le soumettre à nouveau");
            var workflows = Workflows.on(node, "parcel-objects");
            Expect.that(workflows.forget(ID) && workflows.status(ID) == null, "le workflow est inconnu");
            long known = calls(trace);
            Expect.that(workflows.submit(workflow).created(), "l'identifiant sert à nouveau");
            show(out, finished(node));
            Expect.that(calls(trace) - known >= ROUTES, "toutes les tournées sont simulées à nouveau");
            Expect.that(rows(database).equals(expected), "la base a reconnu l'export");
            out.println("tout est recalculé, et la table garde ses " + expected.size() + " lignes une seule fois");
        } finally {
            try (Stream<Path> files = Files.walk(dir)) {
                files.sorted(Comparator.reverseOrder())
                        .forEach(path -> path.toFile().delete());
            }
        }
    }

    private static Workflow workflow(FrozenCode code, DurableBatches batches, Path trace) throws Exception {
        var builder = Workflow.named(ID, code);
        var routes = builder.input("routes", batches.freeze("routes/2026-12-24", "routes"), Long.class, Route.class);
        var late = builder.batch("late", 0, ROUTES, new Simulate(42, trace.toString(), routes), CREDITS);
        var totals = builder.dataset("by-depot", new ByDepot(routes, late));
        builder.export("report", new Report(totals), "parcels", ParcelDatabase.TABLE);
        return builder.build();
    }

    private static Map<Long, Route> routes() {
        var random = new SplittableRandom(7);
        return LongStream.range(0, ROUTES)
                .boxed()
                .collect(Collectors.toMap(
                        index -> index,
                        index -> new Route(
                                DEPOTS.get(Math.min(random.nextInt(8), random.nextInt(8))), // des dépôts inégaux
                                VEHICLES.get(random.nextInt(3)),
                                random.nextInt(18, 141),
                                random.nextInt(6, 95))));
    }

    /** Le même rapport, dans un seul thread. */
    private static List<String> expected(Map<Long, Route> routes) {
        var totals = new TreeMap<String, Total>();
        routes.forEach((index, route) -> totals.merge(
                route.depot(), new Total(1, route.parcels(), Simulate.late(42, index, route)), Total::plus));
        return totals.entrySet().stream()
                .map(line -> line(
                        line.getKey(),
                        line.getValue().routes(),
                        line.getValue().parcels(),
                        line.getValue().late()))
                .toList();
    }

    private static List<String> rows(Connection database) throws SQLException {
        var rows = new ArrayList<String>();
        try (var statement = database.createStatement();
                var found = statement.executeQuery(
                        "SELECT depot, routes, parcels, late FROM " + ParcelDatabase.TABLE + " ORDER BY depot")) {
            while (found.next()) rows.add(line(found.getString(1), found.getInt(2), found.getInt(3), found.getInt(4)));
        }
        return rows;
    }

    private static String line(String depot, int routes, int parcels, int late) {
        return String.format("%-13s %3d tournées  %5d colis  %4d en retard", depot, routes, parcels, late);
    }

    private static WorkflowStatus finished(LegioNode node) {
        var workflows = Workflows.on(node, "parcel-objects");
        for (var step : workflows.status(ID).steps()) {
            Await.until(
                    "fin de l'étape " + step.name(),
                    () -> workflows.status(ID).step(step.name()).state().terminal());
        }
        Await.until("fin du workflow", () -> workflows.status(ID).state().terminal());
        var status = workflows.status(ID);
        Expect.that(status.state() == WorkflowStatus.State.SUCCEEDED, "workflow réussi " + status);
        return status;
    }

    private static void show(DemoOutput out, WorkflowStatus status) {
        status.steps().forEach(step -> out.println(step.name() + "  " + step.state()));
    }

    private static long calls(Path trace) {
        if (!Files.exists(trace)) return 0;
        try (var lines = Files.lines(trace)) {
            return lines.count();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Trois votants, chacun avec son répertoire. La démo tient sur un poste et leur donne trois noms de machine. */
    private static List<LegioNode> start(DemoCluster cluster, Path dir) {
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
                            .persistentMaps("parcel-objects*")
                            .persistenceSync(PersistenceSync.ALWAYS)));
        }
        cluster.awaitMembers(3, nodes.toArray(LegioNode[]::new));
        DemoCluster.awaitRedundancy(nodes.getFirst(), Redundancy.SAFE);
        return nodes;
    }

    /** Une application fournit ses propres JAR. La démo emballe ici les classes de ses étapes. */
    private static Path jar(Path jar) throws IOException {
        var classes = List.of(Route.class, Simulate.class, ByDepot.class, Total.class, Report.class);
        try (var out = new ZipOutputStream(Files.newOutputStream(jar))) {
            for (var type : classes) {
                String path = type.getName().replace('.', '/') + ".class";
                out.putNextEntry(new ZipEntry(path));
                try (var in = type.getClassLoader().getResourceAsStream(path)) {
                    in.transferTo(out);
                }
            }
        }
        return jar;
    }
}
