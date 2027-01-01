package io.fginc.legio.workflow.yaml;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.TestPorts;
import io.fginc.legio.Topology;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.workflow.Workflow;
import io.fginc.legio.workflow.WorkflowSource;
import io.fginc.legio.workflow.WorkflowStatus;
import io.fginc.legio.workflow.Workflows;
import io.fginc.legio.workflow.yaml.internal.Column;
import io.fginc.legio.workflow.yaml.internal.CsvFiles;
import io.fginc.legio.workflow.yaml.internal.Folder;
import io.fginc.legio.workflow.yaml.internal.Type;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDate;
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

    private static final KeyProvider KEYS = KeyProvider.builder()
            .key("k", new byte[KeyProvider.KEY_BYTES])
            .current("k")
            .hmacKey(new byte[KeyProvider.KEY_BYTES])
            .build();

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
                    .keyProvider(KEYS)
                    .map("secret", MapConfig.builder().encrypted(true).build())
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
        System.clearProperty(DATABASE + "url");
        System.clearProperty(DATABASE + "user");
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

    /// A report is replaced by a run that fails, then by one that succeeds.
    @Test
    void keepsTheEarlierReportUntilTheNextOneIsWritten() throws Exception {
        write("ventes.csv", List.of("montant,nombre", "10,5", "7,0"));
        for (String type : List.of("CsvWriter", "ParquetWriter")) {
            String file = """
                    format: 1
                    workflow: %s
                    steps:
                      lignes: { type: CsvReader, path: ventes.csv, columns: { montant: long, nombre: long } }
                      calcul: { type: Apply, from: lignes, columns: { resultat: %s } }
                      sortie: { type: %s, from: calcul, folder: rapport-%s, overwrite: true }
                    """;
            var folder = files.resolve("rapport-" + type);
            var first = run(file.formatted("premier-" + type, "montant + nombre", type, type));
            assertEquals(WorkflowStatus.State.SUCCEEDED, first.state(), first.toString());
            var report = content(folder);
            assertEquals(2, report.size(), report.keySet().toString());

            var failed = run(file.formatted("rate-" + type, "montant / nombre", type, type));
            assertEquals(WorkflowStatus.State.FAILED, failed.state(), failed.toString());
            assertEquals(report, content(folder));

            var last = run(file.formatted("dernier-" + type, "montant - nombre", type, type));
            assertEquals(WorkflowStatus.State.SUCCEEDED, last.state(), last.toString());
            assertEquals(report.keySet(), content(folder).keySet());
            assertFalse(report.equals(content(folder)));
        }
        assertEquals(List.of("montant,nombre,resultat", "10,5,5", "7,0,7"), read("rapport-CsvWriter"));
    }

    /// What a reader sees in a folder, by file name.
    private static Map<String, String> content(Path folder) throws IOException {
        var content = new TreeMap<String, String>();
        try (var listed = Files.list(folder)) {
            for (Path file : listed.toList()) {
                String name = file.getFileName().toString();
                if (!name.startsWith(".")) {
                    content.put(name, new String(Files.readAllBytes(file), StandardCharsets.ISO_8859_1));
                }
            }
        }
        return content;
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
        var source = Workflows.on(nodes.getLast(), "objects")
                .history("deux-branches")
                .source();
        assertTrue(source.text().startsWith("format: 1\nworkflow: deux-branches\n"), source.text());
        assertEquals(
                List.of(List.of("lignes"), List.of("non", "oui"), List.of("oui"), List.of("non")),
                source.steps().stream()
                        .limit(4)
                        .map(WorkflowSource.Step::computedBy)
                        .toList());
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
    void joinsTwoTables() throws Exception {
        write("ventes.csv", List.of("id,ville,prix", "1,Lyon,1.50", "2,Lille,2", "3,,3", "4,Brest,4", "5,Lyon,5"));
        write("villes.csv", List.of("region,ville", "Rhône,Lyon", "Nord,Lille", "Flandre,Lille", "Vide,", "Var,Nice"));
        var file = new StringBuilder("""
                format: 1
                workflow: jointures
                steps:
                  ventes: { type: CsvReader, path: ventes.csv, columns: { id: int, ville: string, prix: decimal } }
                  villes: { type: CsvReader, path: villes.csv, columns: { region: string, ville: string } }
                """);
        for (String type : List.of("inner", "left", "right", "outer", "semi", "anti")) {
            file.append("""
                      j-%1$s: { type: Join, left: ventes, right: villes, joinType: %1$s, keyColumns: [ville] }
                      %1$s: { type: CsvWriter, from: j-%1$s, folder: %1$s }
                    """.formatted(type).indent(2).replaceAll("(?m)^ +", "  "));
        }
        var status = run(file.toString());
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        var pairs = List.of("1,Lyon,1.50,Rhône", "2,Lille,2,Flandre", "2,Lille,2,Nord", "5,Lyon,5,Rhône");
        var left = List.of("3,,3,", "4,Brest,4,");
        var right = List.of(",,,Vide", ",Nice,,Var");
        assertEquals(sorted("id,ville,prix,region", pairs), read("inner"));
        assertEquals(sorted("id,ville,prix,region", pairs, left), read("left"));
        assertEquals(sorted("id,ville,prix,region", pairs, right), read("right"));
        assertEquals(sorted("id,ville,prix,region", pairs, left, right), read("outer"));
        assertEquals(sorted("id,ville,prix", List.of("1,Lyon,1.50", "2,Lille,2", "5,Lyon,5")), read("semi"));
        assertEquals(sorted("id,ville,prix", List.of("3,,3", "4,Brest,4")), read("anti"));
    }

    @SafeVarargs
    private static List<String> sorted(String header, List<String>... parts) {
        var lines = new ArrayList<>(List.of(header));
        for (var part : parts) lines.addAll(part);
        lines.subList(1, lines.size()).sort(null);
        return lines;
    }

    /// Three files with their columns in another order, put together, completed and added up in one step.
    @Test
    void unitesAndCompletes() throws Exception {
        var expected = new TreeMap<String, BigDecimal>();
        var regions = Map.of("Lyon", "Sud", "Lille", "Nord", "Brest", "Ouest", "Nîmes", "Sud");
        for (int month = 1; month <= 3; month++) {
            var lines = new ArrayList<>(List.of(month == 2 ? "montant,ville" : "ville,montant"));
            for (int i = 0; i < 700; i++) {
                String city = CITIES.get((i * 3 + month) % CITIES.size());
                var amount = new BigDecimal((i * 31 + month * 17) % 900).movePointLeft(1);
                String name = city.contains(",") ? '"' + city + '"' : city;
                lines.add(month == 2 ? amount + "," + name : name + "," + amount);
                expected.merge(regions.getOrDefault(city, ""), amount, BigDecimal::add);
            }
            write("mois/" + month + ".csv", lines);
        }
        var cities = new ArrayList<>(List.of("ville,region,habitants"));
        regions.forEach((city, region) -> cities.add(city + "," + region + "," + city.length() * 1000));
        cities.add("Lyon,Sud,7"); // the same region
        write("villes.csv", cities);
        var status = run("""
                format: 1
                workflow: trimestre
                steps:
                  janvier: { type: CsvReader, path: mois/1.csv, columns: { ville: string, montant: decimal } }
                  fevrier: { type: CsvReader, path: mois/2.csv, columns: { montant: decimal, ville: string } }
                  mars: { type: CsvReader, path: mois/3.csv, columns: { ville: string, montant: decimal } }
                  villes:
                    { type: CsvReader, path: villes.csv, columns: { ville: string, region: string, habitants: int } }
                  tout: { type: Union, from: [janvier, fevrier, mars] }
                  regions: { type: Lookup, from: tout, lookup: villes, keyColumns: [ville], take: [region] }
                  total: { type: Aggregate, from: regions, groupBy: [region], agg: { montant: sum } }
                  sortie: { type: CsvWriter, from: total, folder: trimestre }
                """);
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        assertEquals(2, status.steps().size(), status.toString());
        var lines = new ArrayList<String>();
        expected.forEach((region, sum) -> lines.add(region + "," + sum));
        assertEquals(sorted("region,montant", lines), read("trimestre"));
    }

    /// Both sides come from one step, and the keys are numbers written in two ways.
    @Test
    void joinsAStepWithItself() throws Exception {
        write("prix.csv", List.of("prix,ville,nom", "1.5,Lyon,a", "1.50,Lyon,b", "2,Lyon,c", "1.5,Brest,d"));
        var status = run("""
                format: 1
                workflow: paires
                steps:
                  prix: { type: CsvReader, path: prix.csv, columns: { prix: decimal, ville: string, nom: string } }
                  chers: { type: RowFilter, from: prix, filter: prix >= 2 }
                  tous: { type: Union, from: [chers.filter_on, chers.filter_off] }
                  autres: { type: Rename, from: prix, renames: { nom: autre } }
                  paires: { type: Join, left: tous, right: autres, keyColumns: [ville, prix] }
                  sortie: { type: CsvWriter, from: paires, folder: paires }
                """);
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        assertEquals(
                sorted(
                        "prix,ville,nom,autre",
                        List.of(
                                "1.5,Lyon,a,a",
                                "1.5,Lyon,a,b",
                                "1.50,Lyon,b,a",
                                "1.50,Lyon,b,b",
                                "2,Lyon,c,c",
                                "1.5,Brest,d,d")),
                read("paires"));
    }

    /// Written as Parquet, then read again. Column names can hold any character.
    @Test
    void writesAndReadsParquet() throws Exception {
        var lines = new ArrayList<>(List.of("ville,montant,taux,nombre,payé,le jour"));
        for (int i = 0; i < 500; i++) {
            lines.add(CITIES.get(i % 4) + "," + (i % 7 == 0 ? "" : i + ".25") + "," + i / 8.0 + "," + i * 1_000_000_007L
                    + "," + (i % 3 == 0) + ",2026-" + (10 + i % 3) + "-" + (10 + i % 19));
        }
        write("ventes.csv", lines);
        String columns =
                "{ ville: string, montant: decimal, taux: double, nombre: long, payé: boolean, le jour: date }";
        var status = run("""
                format: 1
                workflow: ecrit
                steps:
                  ventes: { type: CsvReader, path: ventes.csv, columns: %s }
                  sortie: { type: ParquetWriter, from: ventes, folder: ventes, decimals: { montant: 2 } }
                """.formatted(columns));
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        status = run("""
                format: 1
                workflow: relit
                steps:
                  ventes: { type: ParquetReader, path: ventes, columns: %s }
                  sortie: { type: CsvWriter, from: ventes, folder: copie }
                  entiers: { type: ParquetReader, path: ventes, columns: { nombre: decimal } }
                  total: { type: Apply, from: entiers, columns: { nombre: nombre * 0.5 } }
                  demis: { type: CsvWriter, from: total, folder: demis }
                """.formatted(columns));
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        assertEquals(sorted(lines.getFirst(), lines.subList(1, lines.size())), read("copie"));
        assertTrue(read("demis").contains("1000000007.0"), "2 * 1,000,000,007 / 2");
    }

    @Test
    void saysWhyParquetIsRefused() throws Exception {
        write("prix.csv", List.of("nom,prix", "a,1.25", "b,2.125"));
        String file = """
                format: 1
                workflow: ${nom}
                parameters: { nom: string }
                steps:
                  prix: { type: CsvReader, path: prix.csv, columns: { nom: string, prix: decimal } }
                  sortie: { type: ParquetWriter, from: prix, folder: "${nom}", decimals: { prix: %d } }
                """;
        var status = run(file.formatted(2), "nom", "deux");
        assertEquals(WorkflowStatus.State.FAILED, status.state(), status.toString());
        assertTrue(status.step("sortie").error().contains("prix"), status.toString());
        status = run(file.formatted(3), "nom", "trois");
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        for (var expected : Map.of(
                        "{ cout: decimal }", "has no column 'cout'. Its columns: nom, prix",
                        "{ prix: double }", "column 'prix' is a decimal, not a double: declare it so")
                .entrySet()) {
            status = run("""
                    format: 1
                    workflow: lit-%d
                    steps:
                      prix: { type: ParquetReader, path: trois, columns: %s }
                      sortie: { type: CsvWriter, from: prix, folder: lu }
                    """.formatted(
                            expected.getKey().length() * 100 + expected.getKey().charAt(2), expected.getKey()));
            assertEquals(WorkflowStatus.State.FAILED, status.state(), status.toString());
            String error = status.step("sortie").error();
            assertTrue(error.contains(expected.getValue()), error);
        }
    }

    private static final String DATABASE = "legio.workflow.database.ventes.";

    /// A database in memory, which the members know by its name.
    private static Connection database() throws SQLException {
        String url = "jdbc:h2:mem:yaml;DB_CLOSE_DELAY=-1";
        System.setProperty(DATABASE + "url", url);
        System.setProperty(DATABASE + "user", "sa");
        var connection = DriverManager.getConnection(url, "sa", "");
        connection.createStatement().execute("DROP ALL OBJECTS");
        return connection;
    }

    @Test
    void readsAndWritesADatabase() throws Exception {
        try (var database = database();
                var sql = database.createStatement()) {
            sql.execute(
                    "CREATE TABLE commandes (id INT, ville VARCHAR(40), prix DECIMAL(10, 2), taux REAL, payee BOOLEAN,"
                            + " jour DATE, ref UUID, vu TIMESTAMP)");
            sql.execute(
                    "INSERT INTO commandes SELECT x, CASE MOD(x, 3) WHEN 0 THEN 'Lyon' WHEN 1 THEN 'Lille' END, x * 0.25,"
                            + " 0.5, MOD(x, 2) = 0, CASE x WHEN -50 THEN DATE '0001-01-01' ELSE DATE '2026-12-31' END,"
                            + " RANDOM_UUID(), NOW() FROM SYSTEM_RANGE(-50, 949)");
            sql.execute("CREATE TABLE totaux (ville VARCHAR(40), prix DECIMAL(20, 2), nombre INT, jour DATE)");
            var status = run("""
                    format: 1
                    workflow: base
                    steps:
                      commandes:
                        type: JdbcReader
                        database: ventes
                        table: commandes
                        columns:
                          { id: long, ville: string, prix: decimal, taux: double, payee: boolean, jour: date, ref: string }
                        ranges: { column: id, from: 0, to: 900, parts: 4 }
                      payees: { type: RowFilter, from: commandes, filter: payee and taux = 0.5 and ref like '%-%' }
                      totaux:
                        type: Aggregate
                        from: payees.filter_on
                        groupBy: [ville]
                        agg: { prix: sum, nombre: { column: id, aggregate: count }, jour: min }
                      sortie: { type: JdbcWriter, from: totaux, database: ventes, table: totaux }
                    """);
            assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
            String all = " (SELECT ville, SUM(prix), COUNT(id), MIN(jour) FROM commandes WHERE payee GROUP BY ville)";
            for (String missing : List.of("SELECT * FROM totaux EXCEPT" + all, all + " EXCEPT SELECT * FROM totaux")) {
                assertFalse(sql.executeQuery(missing).next(), missing);
            }
            var count = sql.executeQuery("SELECT COUNT(*) FROM totaux");
            assertTrue(count.next());
            assertEquals(3, count.getInt(1));
        }
    }

    /// The status is kept on disk: no address in it.
    @Test
    void saysWhyADatabaseRefuses() throws Exception {
        String file = """
                format: 1
                workflow: ${nom}
                parameters: { nom: string }
                steps:
                  a: { type: JdbcReader, database: %s, table: %s, columns: %s }
                  sortie: { type: JdbcWriter, from: a, database: ventes, table: %s }
                """;
        try (var database = database();
                var sql = database.createStatement()) {
            sql.execute("CREATE TABLE t (id INT, vu TIMESTAMP)");
            sql.execute("INSERT INTO t VALUES (1, NOW())");
            sql.execute("CREATE TABLE unique_t (id INT NOT NULL CHECK (id > 1))");
            var refusals = Map.of(
                    "inconnue",
                            List.of(
                                    file.formatted("autre", "t", "{ id: long }", "t"),
                                    "LEGIO_WORKFLOW_DATABASE_AUTRE_URL"),
                    "table", List.of(file.formatted("ventes", "rien", "{ id: long }", "t"), "it refuses the request"),
                    "colonne", List.of(file.formatted("ventes", "t", "{ ie: long }", "t"), "ie"),
                    "type",
                            List.of(
                                    file.formatted("ventes", "t", "{ vu: date }", "t"),
                                    "column 'vu' holds a LocalDateTime, not a date"),
                    "ligne", List.of(file.formatted("ventes", "t", "{ id: long }", "unique_t"), "breaks a constraint"));
            for (var refusal : refusals.entrySet()) {
                var status = run(refusal.getValue().getFirst(), "nom", refusal.getKey());
                assertEquals(WorkflowStatus.State.FAILED, status.state(), status.toString());
                String error = status.step("sortie").error();
                assertTrue(error.contains(refusal.getValue().getLast()), refusal.getKey() + ": " + error);
                assertFalse(error.contains("jdbc:"), error);
            }
        }
    }

    private static Row stock(String product, Object quantity, Object price, LocalDate day) {
        return Row.of(List.of("produit", "quantité", "prix", "jour", "note"), product, quantity, price, day, null);
    }

    /// The map is read as it was at the first submission, even by the step that fills it.
    @Test
    void readsAndWritesMaps() throws Exception {
        var stocks = nodes.get(1).<String, Row>memberMap("stocks");
        var day = LocalDate.parse("2026-12-31");
        for (int i = 0; i < 500; i++) {
            Object quantity = i % 9 == 0 ? null : i % 2 == 0 ? (Object) i : (Object) (long) i;
            stocks.put("p" + i, stock("p" + i, quantity, new BigDecimal("1.50"), day.minusDays(i % 4)));
        }
        var perDay = nodes.get(2).<LocalDate, Row>memberMap("par jour");
        var before = Row.of(List.of("jour"), day.plusDays(1));
        perDay.put(day.plusDays(1), before);
        String text = """
                format: 1
                workflow: inventaire
                steps:
                  stocks:
                    type: MapReader
                    map: stocks
                    columns: { jour: date, produit: string, quantité: long, prix: decimal }
                  remplis: { type: Fill, from: stocks, columns: { quantité: 0 } }
                  retour: { type: MapWriter, from: remplis, map: stocks, key: produit }
                  par-jour: { type: Aggregate, from: stocks, groupBy: [jour], agg: { quantité: sum } }
                  sortie: { type: MapWriter, from: par-jour, map: par jour, key: jour }
                """;
        var status = run(text);
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());

        assertEquals(500, stocks.size());
        for (int i = 0; i < 500; i++) {
            var expected = Row.of(
                    List.of("jour", "produit", "quantité", "prix"),
                    day.minusDays(i % 4),
                    "p" + i,
                    i % 9 == 0 ? 0L : (long) i,
                    new BigDecimal("1.50"));
            assertEquals(expected, stocks.get("p" + i));
        }
        assertEquals(5, perDay.size());
        assertEquals(before, perDay.get(day.plusDays(1)));
        for (int back = 0; back < 4; back++) {
            long sum = 0;
            for (int i = back; i < 500; i += 4) if (i % 9 != 0) sum += i;
            assertEquals(
                    Row.of(List.of("jour", "quantité"), day.minusDays(back), sum), perDay.get(day.minusDays(back)));
        }

        var file = WorkflowFile.parse(text);
        var steps = file.workflow(DurableBatches.on(nodes.get(0), "objects"), Map.of())
                .steps();
        assertEquals(
                List.of("stocks", "par-jour", "retour", "sortie"),
                steps.stream().map(Workflow.Step::name).toList());
        assertEquals(
                steps,
                file.workflow(DurableBatches.on(nodes.get(2), "objects"), Map.of())
                        .steps());
    }

    private static final String COPY = """
            format: 1
            workflow: ${nom}
            parameters: { nom: string, lue: string, vers: string }
            steps:
              lues: { type: MapReader, map: "${lue}", columns: { %s } }
              sortie: { type: MapWriter, from: lues, map: "${vers}", key: %s }
            """;

    @Test
    void saysWhyAMapIsRefused() throws Exception {
        var node = nodes.getFirst();
        var day = LocalDate.parse("2026-12-31");
        var stocks = node.<String, Row>memberMap("stocks");
        for (int i = 0; i < 20; i++) stocks.put("p" + i, stock("p" + i, i / 2 + 0.5, new BigDecimal(i), day));
        node.<String, Row>memberMap("sans produit").put("a", stock(null, 1, null, day));
        node.<String, String>memberMap("textes").put("a", "b");
        String columns = "produit: string";
        var refusals = Map.of(
                "texte", List.of("textes", columns, "copie", "map 'textes' holds a String, not a Row"),
                "colonne", List.of("stocks", "produits: string", "copie", "without a column 'produits'"),
                "nature", List.of("stocks", "quantité: long", "copie", "column 'quantité' holds a Double, not a long"),
                "vide", List.of("sans produit", columns, "copie", "has no value in the key column 'produit'"),
                "double", List.of("stocks", "jour: date", "copie", "several rows have the key 2026-12-31 in 'jour'"),
                "secret", List.of("stocks", columns, "secret", "map 'secret' is encrypted"));
        for (var refusal : refusals.entrySet()) {
            var given = refusal.getValue();
            String key = given.get(1).substring(0, given.get(1).indexOf(':'));
            var status = run(
                    COPY.formatted(given.get(1), key),
                    "nom",
                    refusal.getKey(),
                    "lue",
                    given.get(0),
                    "vers",
                    given.get(2));
            assertEquals(WorkflowStatus.State.FAILED, status.state(), status.toString());
            String error = status.step("sortie").error();
            assertTrue(error.contains(given.getLast()), refusal.getKey() + ": " + error);
        }
        assertEquals(0, node.memberMap("copie").size());
    }

    /// Before anything is submitted.
    @Test
    void saysWhichMapCannotBeCopied() {
        var objects = DurableBatches.on(nodes.getFirst(), "objects");
        var file = WorkflowFile.parse(COPY.formatted("id: long", "id"));
        for (var refusal : Map.of(
                        List.of("inconnue", "copie"), "line 5, step 'lues': Map 'inconnue' is empty or unknown",
                        List.of("secret", "copie"), "line 5, step 'lues': Map 'secret' is encrypted",
                        List.of("objects.rows", "copie"),
                                "line 5, step 'lues': 'objects.rows' keeps the frozen objects",
                        List.of("a", "objects"), "line 6, step 'sortie': 'objects' keeps the frozen objects")
                .entrySet()) {
            var maps = refusal.getKey();
            var refused = assertThrows(
                    WorkflowFileException.class,
                    () -> file.workflow(objects, Map.of("nom", "copie", "lue", maps.get(0), "vers", maps.get(1))));
            assertTrue(refused.getMessage().startsWith(refusal.getValue()), refused.getMessage());
        }
    }

    private static final String CHECK = """
            format: 1
            workflow: ${nom}
            parameters: { nom: string }
            steps:
              lignes: { type: CsvReader, path: lignes.csv, columns: { id: long, ville: string, montant: decimal } }
              controle: { type: Check, from: lignes, %s }
              sortie: { type: CsvWriter, from: controle, folder: "${nom}" }
            """;

    /// The rows go on as they are, those that come twice too.
    @Test
    void letsTheRowsThatFollowTheRulesGoOn() throws Exception {
        var lines = List.of("id,ville,montant", "1,Lyon,1.50", "2,Lyon,1.5", "3,,0", "3,,0");
        write("lignes.csv", lines);
        var rules = Map.of(
                "tout", "notNull: [id, montant], condition: \"montant >= 0 and id < 10\", rows: { least: 4, most: 4 }",
                "unique", "unique: [id, ville, montant]",
                "compte", "rows: { most: 5 }");
        for (var rule : rules.entrySet()) {
            boolean unique = rule.getKey().equals("unique");
            write("lignes.csv", unique ? lines.subList(0, 4) : lines);
            var status = run(CHECK.formatted(rule.getValue()), "nom", rule.getKey());
            assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
            assertEquals(unique ? lines.subList(0, 4) : lines, read(rule.getKey()));
        }
        write("lignes.csv", List.of("id,ville,montant"));
        var status = run(CHECK.formatted("rows: { most: 0 }, unique: [id]"), "nom", "vide");
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
    }

    @Test
    void stopsBeforeWritingWhenARuleIsBroken() throws Exception {
        var refusals = Map.of(
                "notNull: [id, ville]", "'ville' has no value in the row {id=3, ville=null, montant=0}",
                "condition: montant > 0", "'montant > 0' is not true for the row {id=3, ville=null, montant=0}",
                "condition: ville <> 'Metz'", "'ville <> 'Metz'' is not true for the row {id=3, ville=null, montant=0}",
                "unique: [montant]", "several rows have {montant=1.5}",
                "rows: { least: 4 }", "there are 3 rows, and 'rows' expects at least 4",
                "rows: { most: 2 }", "there are 3 rows, and 'rows' expects at most 2");
        write("lignes.csv", List.of("id,ville,montant", "1,Lyon,1.50", "2,Lyon,1.5", "3,,0"));
        int number = 0;
        for (var refusal : refusals.entrySet()) {
            requireRefusal("faux-" + number++, refusal.getKey(), refusal.getValue());
        }
        write("lignes.csv", List.of("id,ville,montant"));
        requireRefusal("vide", "rows: { least: 1 }", "there are 0 rows, and 'rows' expects at least 1");
    }

    private void requireRefusal(String name, String rule, String expected) throws Exception {
        var status = run(CHECK.formatted(rule), "nom", name);
        assertEquals(WorkflowStatus.State.FAILED, status.state(), status.toString());
        String error = status.step("controle").error();
        assertTrue(error.contains(expected), rule + ": " + error);
        assertEquals(0, status.step("sortie").attempts());
        assertFalse(Files.exists(files.resolve(name)));
    }

    /// A file of 80 MB makes two parts, which the members share.
    @Test
    void sharesALargeCsvFile() throws Exception {
        long expected = 0;
        String note = "x".repeat(1_000);
        try (var out = Files.newBufferedWriter(files.resolve("gros.csv"))) {
            out.write("ville,montant,note\n");
            for (int i = 0; i < 80_000; i++) {
                out.write(CITIES.get(i % 4) + "," + i + "," + note + "\n");
                if (i % 4 == 2) expected += i;
            }
        }
        var columns = List.of(new Column("ville", Type.STRING));
        assertEquals(
                2, new CsvFiles("gros.csv", ',', true, false, columns).splits().size());
        assertEquals(
                1, new CsvFiles("gros.csv", ',', true, true, columns).splits().size());
        var status = run("""
                format: 1
                workflow: gros
                steps:
                  lignes: { type: CsvReader, path: gros.csv, columns: { ville: string, montant: long } }
                  totaux: { type: Aggregate, from: lignes, groupBy: [ville], agg: { montant: sum } }
                  sortie: { type: CsvWriter, from: totaux, folder: gros }
                """);
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        assertTrue(read("gros").contains("Brest," + expected), read("gros").toString());
    }

    @Test
    void readsALineBreakInAFieldWhenToldSo() throws Exception {
        write("notes.csv", List.of("id,note", "1,\"deux", "lignes\"", "2,une"));
        String text = """
                format: 1
                workflow: notes-%s
                steps:
                  notes: { type: CsvReader, path: notes.csv, multiline: %s, columns: { id: long, note: string } }
                  numeros: { type: Select, from: notes, columns: [id] }
                  sortie: { type: CsvWriter, from: numeros, folder: numeros }
                """;
        var status = run(text.formatted("non", false));
        assertEquals(WorkflowStatus.State.FAILED, status.state(), status.toString());
        String error = status.step("sortie").error();
        assertTrue(error.contains("A field holds a line break at line 2"), error);
        assertTrue(error.contains("set multiline to true"), error);
        status = run(text.formatted("oui", true));
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        assertEquals(List.of("id", "1", "2"), read("numeros"));
    }

    private static final String LOOKUP = """
            format: 1
            workflow: enrichir
            steps:
              ventes: { type: CsvReader, path: ventes.csv, columns: { id: int } }
              noms: { type: CsvReader, path: noms.csv, columns: { id: int, nom: string } }
              complet: { type: Lookup, from: ventes, lookup: noms, keyColumns: [id] }
              sortie: { type: CsvWriter, from: complet, folder: complet }
            """;

    @Test
    void refusesALookupThatHesitates() throws Exception {
        write("ventes.csv", List.of("id", "1", "2"));
        write("noms.csv", List.of("id,nom", "1,Ada", "2,Bob", "2,Bill"));
        var status = run(LOOKUP);
        assertEquals(WorkflowStatus.State.FAILED, status.state(), status.toString());
        String error = status.step("sortie").error();
        assertTrue(error.contains("the lookup has several rows for {id=2}"), error);
    }

    /// Beyond 16 MiB, the table is not copied to the members.
    @Test
    void looksUpInALargeTable() throws Exception {
        var names = new ArrayList<>(List.of("id,nom"));
        for (int i = 0; i < 100_000; i++) names.add(i + "," + ("nom-" + i + "-").repeat(20));
        write("noms.csv", names);
        write("ventes.csv", List.of("id", "7", "99999", "100000"));
        var status = run(LOOKUP);
        assertEquals(WorkflowStatus.State.SUCCEEDED, status.state(), status.toString());
        assertEquals(sorted("id,nom", List.of(names.get(8), names.get(100_000), "100000,")), read("complet"));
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
