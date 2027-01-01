package io.fginc.legio.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.fginc.legio.TestPorts;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** A file on the machine of the user runs on servers that were only given a directory and voters. */
@Timeout(300)
class WorkflowCommandTest {
    private static final List<String> VOTERS = List.of("A", "B", "C");
    private static final String PLANNER = "planner-token-for-tests";
    private static final String READER = "reader-token-for-tests";

    private static final String FILE = """
            format: 1
            workflow: stock-${version}
            parameters:
              version: string
              minimum: { type: decimal, default: 14 }
            steps:
              stock:
                type: CsvReader
                path: stock.csv
                delimiter: ;
                columns: { produit: string, quantite: int, prix: decimal }
              gros: { type: RowFilter, from: stock, filter: "quantite * prix > ${minimum}" }
              sortie: { type: CsvWriter, from: gros.filter_on, folder: "gros-${version}" }
            """;

    @TempDir
    Path dir;

    private final List<Process> servers = new ArrayList<>();
    private int[] ports;
    private Path files;

    private record Answer(ExitCode code, String out, String err) {}

    @AfterEach
    void stopServers() throws InterruptedException {
        for (Process server : servers) server.destroyForcibly().waitFor();
    }

    @Test
    void aFileIsCheckedSubmittedOnceAndFollowedFromAnyServer() throws Exception {
        files = Files.createDirectory(dir.resolve("files"));
        Files.writeString(files.resolve("stock.csv"), """
                produit;quantite;prix
                stylo;12;1.20
                cahier;3;4.50
                gomme;;0.80
                classeur;40;6.00
                """);
        ports = TestPorts.free(6);
        for (int i = 0; i < 3; i++) servers.add(start(i));
        await("three members", this::ready);

        String wrong = write("wrong.yaml", FILE.replace("* prix", "* pris"));
        for (String verb : List.of("check", "submit")) {
            var refused = run(0, PLANNER, "workflow", verb, wrong, "version=v1");
            assertEquals(ExitCode.INVALID, refused.code(), refused.err());
            assertTrue(refused.err().startsWith("legio: line 12, step 'gros': "), refused.err());
            assertTrue(refused.err().contains("did you mean 'prix'"), refused.err());
        }

        String file = write("stock.yaml", FILE);
        assertEquals("stock-v1: nothing to correct", legio(0, "workflow", "check", file, "version=v1"));
        assertEquals(
                ExitCode.SERVER,
                run(0, PLANNER, "workflow", "status", "stock-v1").code(),
                "a check runs nothing");
        assertEquals(
                ExitCode.AUTH,
                run(0, READER, "workflow", "submit", file, "version=v1").code());

        var receipt = json(0, "workflow", "submit", file, "version=v1", "--json");
        assertEquals("stock-v1", receipt.get("id").getAsString());
        assertTrue(receipt.get("created").getAsBoolean());
        await("end of the workflow", () -> {
            String state = json(1, "workflow", "status", "stock-v1", "--json")
                    .get("state")
                    .getAsString();
            assertFalse(List.of("FAILED", "CANCELLED").contains(state), state);
            return state.equals("SUCCEEDED");
        });
        var lines = Files.readAllLines(files.resolve("gros-v1/part-00000.csv"));
        assertEquals(3, lines.size(), lines::toString);
        assertTrue(lines.get(1).startsWith("stylo,") && lines.get(2).startsWith("classeur,"), lines::toString);
        String shown = legio(2, "workflow", "status", "stock-v1");
        assertTrue(shown.matches("(?s)stock-v1 SUCCEEDED, accepted \\S+\n  sortie  SUCCEEDED.*"), shown);

        var again = json(2, "workflow", "submit", file, "version=v1", "--json");
        assertFalse(again.get("created").getAsBoolean());
        assertEquals(receipt.get("acceptedAt"), again.get("acceptedAt"));
        var changed = run(0, PLANNER, "workflow", "submit", file, "version=v1", "minimum=100");
        assertEquals(ExitCode.SERVER, changed.code(), changed.out());
        assertTrue(changed.err().contains("HTTP 409") && changed.err().contains("another definition"), changed.err());

        // The right opens the maps too. One that cannot be copied is refused at once, like a fault of the file.
        String reading = write("map.yaml", """
                format: 1
                workflow: read-${map}
                parameters:
                  map: string
                steps:
                  stocks: { type: MapReader, map: "${map}", columns: { produit: string, prix: decimal } }
                  sortie: { type: CsvWriter, from: stocks, folder: "from-${map}" }
                """);
        legio(0, "workflow", "check", reading, "map=stocks");
        var unknown = run(0, PLANNER, "workflow", "submit", reading, "map=stocks");
        assertEquals(ExitCode.INVALID, unknown.code(), unknown.err());
        assertTrue(unknown.err().startsWith("legio: line 6, step 'stocks': "), unknown.err());
        String filling = write("fill.yaml", """
                format: 1
                workflow: fill
                steps:
                  stock:
                    type: CsvReader
                    path: stock.csv
                    delimiter: ;
                    columns: { produit: string, quantite: int, prix: decimal }
                  rangement: { type: MapWriter, from: stock, map: stocks, key: produit }
                """);
        legio(0, "workflow", "submit", filling);
        await("filled map", () -> legio(0, "workflow", "status", "fill").startsWith("fill SUCCEEDED"));
        legio(1, "workflow", "submit", reading, "map=stocks");
        await("read map", () -> legio(0, "workflow", "status", "read-stocks").startsWith("read-stocks SUCCEEDED"));
        assertEquals(
                5,
                Files.readAllLines(files.resolve("from-stocks/part-00000.csv")).size());

        // A folder already written is refused while the file runs, and the status says why.
        String same = write("same.yaml", FILE.replace("workflow: stock-", "workflow: other-"));
        legio(0, "workflow", "submit", same, "version=v1");
        await("failure", () -> legio(0, "workflow", "status", "other-v1").contains("other-v1 FAILED"));
        String failed = legio(0, "workflow", "status", "other-v1");
        assertTrue(failed.matches("(?s).*\n  sortie  FAILED  .*gros-v1.*"), failed);
    }

    private boolean ready() throws IOException {
        for (Process server : servers)
            if (!server.isAlive()) throw new AssertionError("A server stopped: " + Files.readString(log("A")));
        for (int i = 0; i < 3; i++) {
            var info = run(i, null, "info", "--json");
            var persistence = run(i, null, "persistence", "--json");
            if (info.code() != ExitCode.OK || persistence.code() != ExitCode.OK) return false;
            var cluster = JsonParser.parseString(info.out()).getAsJsonObject();
            var phase = JsonParser.parseString(persistence.out()).getAsJsonObject();
            if (cluster.getAsJsonArray("members").size() != 3
                    || !cluster.get("redundancy").getAsString().equals("SAFE")
                    || !phase.get("phase").getAsString().equals("SERVING")) return false;
        }
        return true;
    }

    private String write(String name, String text) throws IOException {
        return Files.writeString(dir.resolve(name), text).toString();
    }

    /** With the operator token when {@code token} is null. */
    private Answer run(int server, String token, String... words) {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        var env = Map.of(
                "LEGIO_SERVER",
                "http://127.0.0.1:" + ports[3 + server],
                "LEGIO_TOKEN",
                token == null ? "operator-token-for-tests" : token);
        ExitCode code;
        try (var output = new PrintStream(out, true, StandardCharsets.UTF_8);
                var errors = new PrintStream(err, true, StandardCharsets.UTF_8)) {
            code = new Cli(env, new ByteArrayInputStream(new byte[0]), output, errors, false).run(words);
        }
        return new Answer(
                code,
                out.toString(StandardCharsets.UTF_8).strip(),
                err.toString(StandardCharsets.UTF_8).strip());
    }

    private String legio(int server, String... words) {
        var answer = run(server, PLANNER, words);
        assertEquals(ExitCode.OK, answer.code(), () -> String.join(" ", words) + ": " + answer.err());
        return answer.out();
    }

    private JsonObject json(int server, String... words) {
        return JsonParser.parseString(legio(server, words)).getAsJsonObject();
    }

    private void await(String what, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        while (!condition.call()) {
            if (System.nanoTime() > deadline)
                throw new AssertionError("Timed out waiting for " + what + "\n" + Files.readString(log("A")));
            Thread.sleep(100);
        }
    }

    private Path log(String name) {
        return dir.resolve(name + ".log");
    }

    private Process start(int index) throws IOException {
        String name = VOTERS.get(index);
        var builder = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        System.getProperty("java.class.path"),
                        "io.fginc.legio.server.LegioServer")
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(log(name).toFile());
        Map<String, String> env = builder.environment();
        env.keySet().removeIf(key -> key.startsWith("LEGIO_"));
        env.put("LEGIO_CLUSTER_NAME", dir.getFileName().toString());
        env.put("LEGIO_NODE_ID", name);
        env.put("LEGIO_HOST", "machine-" + name);
        env.put("LEGIO_CP_VOTERS", String.join(",", VOTERS));
        env.put("LEGIO_DATA_DIR", dir.resolve("data-" + name).toString());
        env.put("LEGIO_PARTITION_COUNT", "13");
        env.put("LEGIO_PERSISTENT_MAPS", "durable-objects*");
        env.put("LEGIO_PERSISTENCE_SYNC", "always");
        env.put("LEGIO_WORKFLOW_FILES", files.toString());
        env.put("LEGIO_BIND_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PUBLIC_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PORT", Integer.toString(ports[index]));
        env.put("LEGIO_SEEDS", "127.0.0.1:" + ports[0] + ",127.0.0.1:" + ports[1] + ",127.0.0.1:" + ports[2]);
        env.put("LEGIO_MULTICAST", "false");
        env.put("LEGIO_BANNER", "false");
        env.put("LEGIO_UI", "false");
        env.put("LEGIO_HTTP_PORT", Integer.toString(ports[3 + index]));
        env.put("LEGIO_HTTP_TOKEN", "operator-token-for-tests");
        env.put("LEGIO_HTTP_CLIENTS", "planner:" + PLANNER + ":workflow\nreader:" + READER + ":read=prices");
        env.put("LEGIO_LOG_COLOR", "never");
        return builder.start();
    }
}
