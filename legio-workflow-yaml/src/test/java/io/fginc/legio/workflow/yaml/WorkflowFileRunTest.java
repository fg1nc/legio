package io.fginc.legio.workflow.yaml;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioNode;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.TestPorts;
import io.fginc.legio.Topology;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.workflow.Workflow;
import io.fginc.legio.workflow.WorkflowStatus;
import io.fginc.legio.workflow.Workflows;
import io.fginc.legio.workflow.yaml.internal.Folder;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/// Files run by three members, from CSV to CSV.
@Timeout(240)
class WorkflowFileRunTest {
    private static final List<String> MEMBERS = List.of("A", "B", "C");
    private static final List<String> CITIES = List.of("Lyon", "Lille", "Brest", "Nîmes", "Saint-Lô, centre");

    @TempDir
    Path tmp;

    private final List<LegioNode> nodes = new ArrayList<>();
    private Path files;

    @BeforeEach
    void start() throws Exception {
        files = Files.createDirectory(tmp.resolve("files"));
        System.setProperty(Folder.PROPERTY, files.toString());
        int[] ports = TestPorts.free(3);
        for (int i = 0; i < 3; i++) {
            var config = LegioConfig.builder()
                    .clusterName("yaml-" + ports[0])
                    .nodeId(MEMBERS.get(i))
                    .cpVoters("A", "B", "C")
                    .partitionCount(7)
                    .port(ports[i])
                    .portAutoIncrement(false)
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .multicast(false)
                    .banner(false)
                    .dataDir(tmp.resolve(MEMBERS.get(i)))
                    .topology(Topology.of("", "machine-" + i))
                    .persistentMaps("objects*")
                    .persistenceSync(PersistenceSync.ALWAYS)
                    .service(Workflows.COORDINATION)
                    .service(Datasets.SERVICE);
            for (int port : ports) config.seeds("127.0.0.1:" + port);
            nodes.add(LegioNode.start(config.build()));
        }
        await(() -> nodes.stream()
                .allMatch(node -> node.isReady()
                        && node.members().size() == 3
                        && node.persistence().phase() == PersistenceInfo.Phase.SERVING
                        && node.info().redundancy() == Redundancy.SAFE));
    }

    @AfterEach
    void stop() {
        nodes.forEach(LegioNode::close);
        System.clearProperty(Folder.PROPERTY);
    }

    private static void await(Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        while (!condition.call()) {
            if (System.nanoTime() > deadline) throw new AssertionError("Timed out");
            Thread.sleep(20);
        }
    }

    private WorkflowStatus run(String text, String... values) throws Exception {
        var given = new TreeMap<String, String>();
        for (int i = 0; i < values.length; i += 2) given.put(values[i], values[i + 1]);
        var node = nodes.getFirst();
        var workflow = WorkflowFile.parse(text).workflow(DurableBatches.on(node, "objects"), given);
        var workflows = Workflows.on(node, "objects");
        workflows.submit(workflow);
        await(() -> workflows.status(workflow.id()).state().terminal());
        return workflows.status(workflow.id());
    }

    private void write(String file, List<String> lines) throws IOException {
        Files.createDirectories(files.resolve(file).getParent());
        Files.write(files.resolve(file), lines);
    }

    private List<String> read(String folder) throws IOException {
        var lines = new ArrayList<>(Files.readAllLines(files.resolve(folder).resolve("part-00000.csv")));
        lines.subList(1, lines.size()).sort(null);
        return lines;
    }

    /// 2,000 sales in two files, a tenth without an amount.
    private Map<String, BigDecimal> sales() throws IOException {
        var expected = new TreeMap<String, BigDecimal>();
        for (int file = 0; file < 2; file++) {
            var lines = new ArrayList<>(List.of("id,montant,ville"));
            for (int i = 0; i < 1000; i++) {
                String city = CITIES.get((i * 7 + file) % CITIES.size());
                var amount = new BigDecimal((i * 37 + file * 11) % 250).add(new BigDecimal("0.25"));
                boolean missing = i % 10 == 0;
                lines.add(i + "," + (missing ? "" : amount) + ",\"" + city + "\"");
                if (!missing && amount.compareTo(new BigDecimal(100)) > 0) {
                    expected.merge(city, amount, BigDecimal::add);
                }
            }
            write("ventes/2026-12-31/" + (file == 0 ? "matin.csv" : "soir.csv"), lines);
        }
        return expected;
    }

    @Test
    void readsFiltersSumsAndWrites() throws Exception {
        var expected = sales();
        var status = run(
                WorkflowFileTest.SALES
                        .replace("${day}.csv", "${day}")
                        .replace(", jour: date", "")
                        .replace("      ventes: { column: montant, aggregate: count }\n", ""),
                "day",
                "2026-12-31");
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        // The light steps are computed with those that follow.
        assertEquals(
                List.of("par-ville", "sortie"),
                status.steps().stream().map(WorkflowStatus.Step::name).sorted().toList());
        var lines = new ArrayList<>(List.of("ville,montant"));
        expected.forEach((city, sum) -> lines.add((city.contains(",") ? "\"" + city + "\"" : city) + "," + sum));
        lines.subList(1, lines.size()).sort(null);
        assertEquals(lines, read("rapports/2026-12-31"));
    }

    /// Two branches of one file, whose rows are read once. Equal rows stay as many as they were.
    @Test
    void sharesWhatSeveralStepsRead() throws Exception {
        write("a.csv", List.of("x;n", "a;1", "a;1", "b;", "b;5", ";7", "c;1.50", "c;1.5"));
        var status = run("""
                format: 1
                workflow: deux-branches
                steps:
                  lignes: { type: CsvReader, path: a.csv, delimiter: ;, columns: { x: string, n: decimal } }
                  petites: { type: RowFilter, from: lignes, filter: n < 5 }
                  oui: { type: CsvWriter, from: petites.filter_on, folder: oui }
                  non: { type: CsvWriter, from: petites.filter_off, folder: non }
                  par-x:
                    type: Aggregate
                    from: lignes
                    groupBy: [x]
                    agg:
                      lignes: { column: n, aggregate: count }
                      moyenne: { column: n, aggregate: mean }
                      n: max
                  totaux: { type: CsvWriter, from: par-x, folder: totaux, header: false, delimiter: "\\t" }
                """);
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        assertEquals(
                List.of("lignes", "non", "oui", "par-x", "totaux"),
                status.steps().stream().map(WorkflowStatus.Step::name).sorted().toList());
        assertEquals(List.of("x,n", "a,1", "a,1", "c,1.5", "c,1.50"), read("oui"));
        assertEquals(List.of("x,n", ",7", "b,", "b,5"), read("non"));
        var totals = Files.readAllLines(files.resolve("totaux/part-00000.csv")).stream()
                .sorted()
                .toList();
        assertEquals("\t1\t7.0000\t7", totals.getFirst());
        assertEquals("a\t2\t1.0000\t1", totals.get(1));
        assertEquals("b\t1\t5.0000\t5", totals.get(2));
        assertTrue(totals.get(3).startsWith("c\t2\t1.500000\t1.5"), totals.toString());
    }

    @Test
    void preparesColumns() throws Exception {
        write(
                "stock.csv",
                List.of(
                        "ref;nom;qte;prix;vu;note",
                        "a1;Stylo;12;1.20;2026-12-01;x",
                        "a2;;3;4.50;;y",
                        "a3;Gomme;?;0.80;2026-12-03;",
                        "a4;Règle;;2;2026-12-04;z"));
        var status = run("""
                format: 1
                workflow: colonnes
                parameters: { taux: { type: decimal, default: "1.2" } }
                steps:
                  stock:
                    type: CsvReader
                    path: stock.csv
                    delimiter: ;
                    columns: { ref: string, nom: string, qte: string, prix: decimal, vu: date, note: string }
                  sans-note: { type: Drop, from: stock, columns: [note] }
                  nombres: { type: Cast, from: sans-note, columns: { qte: int, vu: string }, nullOnFail: true }
                  pleins: { type: Fill, from: nombres, columns: { nom: inconnu, qte: 0 } }
                  calcul:
                    type: Apply
                    from: pleins
                    columns:
                      total: qte * prix * ${taux}
                      prix: prix * ${taux}
                      cher: prix > 2
                  noms: { type: Rename, from: calcul, renames: { ref: nom, nom: ref } }
                  choix: { type: Select, from: noms, columns: [total, nom, ref, prix, cher, vu, qte] }
                  sortie: { type: CsvWriter, from: choix, folder: colonnes }
                """);
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        assertEquals(1, status.steps().size(), "no exchange, no step");
        assertEquals(
                List.of(
                        "total,nom,ref,prix,cher,vu,qte",
                        "0.0,a4,Règle,2.4,false,2026-12-04,0",
                        "0.000,a3,Gomme,0.960,false,2026-12-03,0",
                        "16.200,a2,inconnu,5.400,true,,3",
                        "17.280,a1,Stylo,1.440,false,2026-12-01,12"),
                read("colonnes"));
    }

    /// The rows come from several files, so that the members meet the same key.
    @Test
    void keepsOneRowPerKey() throws Exception {
        for (int file = 0; file < 4; file++) {
            var lines = new ArrayList<>(List.of("prix,ville,jour"));
            for (int i = 0; i < 300; i++) {
                String price = List.of("1.5", "1.50", "2", "").get((i + file) % 4);
                lines.add(price + "," + CITIES.get(i % 4) + ",2026-12-" + (10 + (i * 7 + file) % 20));
            }
            write("double/" + file + ".csv", lines);
        }
        var status = run("""
                format: 1
                workflow: doublons
                steps:
                  lignes: { type: CsvReader, path: double, columns: { prix: decimal, ville: string, jour: date } }
                  paires: { type: Select, from: lignes, columns: [prix, ville] }
                  uniques: { type: Distinct, from: paires }
                  a: { type: CsvWriter, from: uniques, folder: uniques }
                  par-ville: { type: Distinct, from: lignes, keyColumns: [ville] }
                  b: { type: CsvWriter, from: par-ville, folder: par-ville }
                  tout: { type: Distinct, from: lignes, keyColumns: [jour, ville, prix] }
                  jours: { type: Aggregate, from: tout, groupBy: [ville], agg: { jour: count } }
                  c: { type: CsvWriter, from: jours, folder: jours }
                """);
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        var pairs = new java.util.TreeSet<String>();
        var first = new TreeMap<String, String>();
        var days = new TreeMap<String, java.util.Set<String>>();
        for (int file = 0; file < 4; file++) {
            for (int i = 0; i < 300; i++) {
                String price = List.of("1.5", "1.5", "2", "").get((i + file) % 4);
                String city = CITIES.get(i % 4);
                String day = "2026-12-" + (10 + (i * 7 + file) % 20);
                pairs.add(price + "," + city);
                days.computeIfAbsent(city, c -> new java.util.TreeSet<>()).add(price + day);
                if (price.equals("1.5")) first.merge(city, day, (a, b) -> a.compareTo(b) <= 0 ? a : b);
            }
        }
        assertEquals(new ArrayList<>(pairs), read("uniques").subList(1, pairs.size() + 1));
        var kept = read("par-ville");
        assertEquals("prix,ville,jour", kept.getFirst());
        assertEquals(4, kept.size() - 1);
        for (String line : kept.subList(1, 5)) {
            var values = line.split(",");
            assertTrue(values[0].startsWith("1.5"), "the smallest price: " + line);
        }
        assertEquals(
                days.entrySet().stream()
                        .map(d -> d.getKey() + "," + d.getValue().size())
                        .toList(),
                read("jours").subList(1, 5));
    }

    @Test
    void saysWhichValueCannotBeConverted() throws Exception {
        write("n.csv", List.of("n", "3", "2.5"));
        var status = run("""
                format: 1
                workflow: conversion
                steps:
                  lignes: { type: CsvReader, path: n.csv, columns: { n: decimal } }
                  entiers: { type: Cast, from: lignes, columns: { n: int } }
                  sortie: { type: CsvWriter, from: entiers, folder: n }
                """);
        assertEquals(WorkflowStatus.State.FAILED, status.state(), status.toString());
        String error = status.step("sortie").error();
        assertTrue(error.contains("column n: '2.5' is not a long"), error);
    }

    @Test
    void saysWhyAFileCannotBeRead() throws Exception {
        String copy = """
                format: 1
                workflow: ${nom}
                parameters: { nom: string }
                steps:
                  lignes: { type: CsvReader, path: "${nom}.csv", columns: { montant: decimal } }
                  copie: { type: CsvWriter, from: lignes, folder: "copie-${nom}" }
                """;
        write("sans-colonne.csv", List.of("ville,total", "Lyon,3"));
        write("sans-nombre.csv", List.of("montant", "3", "trois"));
        Files.createSymbolicLink(files.resolve("lien.csv"), Files.writeString(tmp.resolve("dehors.csv"), "montant\n1"));
        for (var expected : Map.of(
                        "absent", "absent.csv",
                        "sans-colonne", "has no column 'montant'. Its columns: ville, total",
                        "sans-nombre", "line 3, column montant: 'trois' is not DECIMAL",
                        "lien", "leaves the directory of the workflows")
                .entrySet()) {
            var status = run(copy, "nom", expected.getKey());
            assertEquals(WorkflowStatus.State.FAILED, status.state(), status.toString());
            String error = status.step("copie").error();
            assertTrue(error.contains(expected.getValue()), error);
        }
    }

    /// Submitting the file again finds the same workflow.
    @Test
    void theSameFileGivesTheSameWorkflow() throws Exception {
        var steps = new ArrayList<List<Workflow.Step>>();
        for (var node : nodes) {
            steps.add(WorkflowFile.parse(WorkflowFileTest.SALES)
                    .workflow(DurableBatches.on(node, "objects"), Map.of("day", "2026-12-31"))
                    .steps());
        }
        assertEquals(steps.get(0), steps.get(1));
        assertEquals(steps.get(0), steps.get(2));
    }
}
