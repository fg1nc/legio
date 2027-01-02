package io.fginc.legio.examples.compute;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.fginc.legio.batch.SimulationSeed;
import io.fginc.legio.cli.Cli;
import io.fginc.legio.cli.ExitCode;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.ChildServer;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

/**
 * Une clôture lancée avec la seule commande {@code legio}. Trois vrais serveurs reçoivent un JAR qu'ils
 * ne connaissent pas. L'un est tué, puis les deux autres en plein calcul. Tous sont relancés. La même commande retrouve le
 * reçu et le calcul continue après le dernier segment validé.
 */
public final class DurableCommand {
    private static final String TOKEN = "jeton-operateur-de-demo";
    private static final int SCENARIOS = 1_000;
    private static final int SEED = 42;
    private static final int STEPS = 1_000_000;
    private static final int PAGE = 256;
    private static final long[] POSITIONS = {1_250_000, 480_000, 2_900_000};

    private final DemoOutput out;
    private final Path dir;
    private final int[] ports = ChildServer.ports(6);
    private final List<ChildServer> servers = new ArrayList<>();

    private DurableCommand(DemoOutput out, Path dir) {
        this.out = out;
        this.dir = dir;
    }

    public static void main(String[] args) throws Exception {
        Demos.main("durable-command");
    }

    public static void run(DemoOutput out) throws Exception {
        Path dir = Files.createTempDirectory("legio-durable-command");
        var demo = new DurableCommand(out, dir);
        try {
            demo.play();
        } finally {
            demo.kill();
            try (Stream<Path> files = Files.walk(dir)) {
                files.sorted(Comparator.reverseOrder())
                        .forEach(path -> path.toFile().delete());
            }
        }
    }

    private void play() throws Exception {
        out.step("Trois serveurs, trois positions et un JAR qu'aucun serveur ne connaît");
        startAll();
        for (int i = 0; i < POSITIONS.length; i++) legio("put", "positions", "p" + i, Long.toString(POSITIONS[i]));
        Path jar = jar();

        out.step("Figer les positions du jour");
        show("batch", "freeze", "positions", "as=positions/2026-12-24");

        out.step("Lancer la clôture");
        String[] submit = {
            "batch",
            "submit",
            "cloture-42",
            "sample.Scenario",
            "0",
            Integer.toString(SCENARIOS),
            "resultats-42",
            "jar=" + jar,
            "param.seed=" + SEED,
            "param.steps=" + STEPS,
            "source=positions/2026-12-24"
        };
        String receipt = show(submit);
        Expect.that(receipt.startsWith("cloture-42 accepted "), "la clôture est acceptée");
        legio("put", "positions", "p0", "0");

        out.step("Tuer un serveur : le calcul continue, sans marge");
        Await.until("un premier segment enregistré", () -> {
            Expect.that(!finished(), "le calcul est en cours");
            return status().get("saved").getAsInt() > 0;
        });
        show("batch", "status", "cloture-42");
        servers.removeLast().kill();
        Await.until("l'absence de C", () -> margin().equals("NO_MARGIN"));
        show("batch", "status", "cloture-42");

        out.step("Tuer aussi les deux autres en plein calcul");
        Expect.that(!finished(), "le calcul est en cours");
        int saved = status().get("saved").getAsInt();
        kill();
        startAll();

        out.step("Relancer la même commande");
        String again = show(submit);
        Expect.that(again.equals(receipt.replace(" accepted ", " already accepted ")), "même reçu");
        Expect.that(status().get("saved").getAsInt() >= saved, "aucun résultat enregistré n'est perdu");
        Await.until("la fin de la clôture", this::finished);
        show("batch", "status", "cloture-42");
        show("batch", "result", "cloture-42");
        check();
        out.println(SCENARIOS + " résultats identiques au calcul séquentiel sur les positions figées");
        show("batch", "remove", "cloture-42");
    }

    private boolean finished() {
        var status = status();
        String state = status.get("state").getAsString();
        Expect.that(!state.equals("FAILED") && !state.equals("CANCELLED"), "la clôture continue " + status);
        return state.equals("SUCCEEDED");
    }

    private JsonObject status() {
        return json("batch", "status", "cloture-42", "--json");
    }

    private String margin() {
        return status().getAsJsonObject("protection").get("margin").getAsString();
    }

    /** Chaque indice est présent une fois, avec la valeur du calcul séquentiel. */
    private void check() {
        String revision =
                json("batch", "open", "cloture-42", "--json").get("revision").getAsString();
        long[] expected = IntStream.range(0, SCENARIOS)
                .parallel()
                .mapToLong(DurableCommand::scenario)
                .toArray();
        int next = 0;
        while (next < SCENARIOS) {
            String page = legio("batch", "page", "cloture-42", revision, "" + next, "" + PAGE, "--json");
            for (var element : JsonParser.parseString(page).getAsJsonArray()) {
                var row = element.getAsJsonObject();
                Expect.that(row.get("index").getAsLong() == next, "indice " + next);
                Expect.that(row.get("value").getAsString().equals(Long.toString(expected[next])), "scénario " + next);
                next++;
            }
        }
    }

    private static long scenario(int index) {
        long shock = new SplittableRandom(new SimulationSeed(SEED).forIndex(index))
                .longs(STEPS, -5, 6)
                .sum();
        return LongStream.of(POSITIONS).map(cents -> cents * shock / 10_000).sum();
    }

    private String show(String... words) {
        out.println("$ legio " + String.join(" ", words).replace(dir + "/", ""));
        String answer = legio(words);
        out.println(answer);
        return answer;
    }

    private JsonObject json(String... words) {
        return JsonParser.parseString(legio(words)).getAsJsonObject();
    }

    private String legio(String... words) {
        var err = new ByteArrayOutputStream();
        var answer = new ByteArrayOutputStream();
        ExitCode code = run(answer, err, words);
        Expect.that(code == ExitCode.OK, "legio " + String.join(" ", words) + " : " + err);
        return answer.toString(StandardCharsets.UTF_8).strip();
    }

    private ExitCode run(ByteArrayOutputStream answer, ByteArrayOutputStream err, String... words) {
        var env = Map.of("LEGIO_SERVER", "http://127.0.0.1:" + ports[3], "LEGIO_TOKEN", TOKEN);
        try (var output = new PrintStream(answer, true, StandardCharsets.UTF_8);
                var errors = new PrintStream(err, true, StandardCharsets.UTF_8)) {
            return new Cli(env, new ByteArrayInputStream(new byte[0]), output, errors).run(words);
        }
    }

    private Path jar() throws IOException {
        Path jar = dir.resolve("calcul.jar");
        try (var target = new ZipOutputStream(Files.newOutputStream(jar))) {
            for (String file : List.of("sample/Scenario.class", "sample/Scenario$Shock.class")) {
                Expect.that(getClass().getResource("/" + file) == null, "la classe est absente des serveurs");
                target.putNextEntry(new ZipEntry(file));
                try (var source = getClass().getResourceAsStream("/bundles/" + file)) {
                    source.transferTo(target);
                }
            }
        }
        return jar;
    }

    private void startAll() throws IOException {
        for (int i = 0; i < 3; i++) servers.add(ChildServer.start(settings(i)));
        Await.until("les trois serveurs", () -> {
            Expect.that(servers.stream().allMatch(ChildServer::isAlive), "les serveurs tournent");
            var answer = new ByteArrayOutputStream();
            return run(answer, new ByteArrayOutputStream(), "info", "--json") == ExitCode.OK
                    && JsonParser.parseString(answer.toString(StandardCharsets.UTF_8))
                                    .getAsJsonObject()
                                    .getAsJsonArray("members")
                                    .size()
                            == 3;
        });
    }

    private void kill() throws InterruptedException {
        for (var server : servers) server.kill();
        servers.clear();
    }

    /** La configuration d'un serveur de production, sauf les trois noms de machine déclarés sur un seul poste. */
    private Map<String, String> settings(int index) {
        String id = "ABC".substring(index, index + 1);
        return Map.ofEntries(
                Map.entry("LEGIO_CLUSTER_NAME", dir.getFileName().toString()),
                Map.entry("LEGIO_NODE_ID", id),
                Map.entry("LEGIO_HOST", "machine-" + id),
                Map.entry("LEGIO_CP_VOTERS", "A,B,C"),
                Map.entry("LEGIO_DATA_DIR", dir.resolve(id).toString()),
                Map.entry("LEGIO_PARTITION_COUNT", "13"),
                Map.entry("LEGIO_PERSISTENT_MAPS", "durable-objects*,resultats*"),
                Map.entry("LEGIO_PERSISTENCE_SYNC", "always"),
                Map.entry("LEGIO_BIND_ADDRESS", "127.0.0.1"),
                Map.entry("LEGIO_PUBLIC_ADDRESS", "127.0.0.1"),
                Map.entry("LEGIO_PORT", Integer.toString(ports[index])),
                Map.entry("LEGIO_SEEDS", "127.0.0.1:" + ports[0] + ",127.0.0.1:" + ports[1] + ",127.0.0.1:" + ports[2]),
                Map.entry("LEGIO_MULTICAST", "false"),
                Map.entry("LEGIO_BANNER", "false"),
                Map.entry("LEGIO_UI", "false"),
                Map.entry("LEGIO_HTTP_PORT", Integer.toString(ports[3 + index])),
                Map.entry("LEGIO_HTTP_TOKEN", TOKEN));
    }
}
