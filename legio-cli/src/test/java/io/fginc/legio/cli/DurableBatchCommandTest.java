package io.fginc.legio.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.fginc.legio.TestPorts;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The command sends classes compiled here, which neither the servers nor this test have on their class path. */
@Timeout(300)
class DurableBatchCommandTest {
    private static final List<String> VOTERS = List.of("A", "B", "C");
    private static final String TOKEN = "operator-token-for-tests";
    private static final int END = 600;
    private static final int SEGMENT = 256;

    private static final String FUNCTION = """
            package app;

            import io.fginc.legio.batch.DurableBatch;
            import java.nio.file.*;

            /** Past the first segment, notes the index in calls then waits for the file gate. */
            public record Shock(long seed, double rate, String calls, String gate) implements DurableBatch.Function<Long> {
                @Override
                public Long apply(long index, DurableBatch.Sources sources) throws Exception {
                    Path gateFile = Path.of(gate);
                    if (index >= 256 && !Files.exists(gateFile)) {
                        Files.writeString(Path.of(calls, index + "-" + ProcessHandle.current().pid()), "");
                        while (!Files.exists(gateFile)) Thread.sleep(20);
                    }
                    String amount = sources.<String, String>map("positions").get("p" + index % 3);
                    return Amounts.shocked(amount, seed + index, rate);
                }
            }
            """;
    private static final String DEPENDENCY = """
            package app;

            public final class Amounts {
                static long shocked(String amount, long shock, double rate) {
                    return (long) (Long.parseLong(amount) * shock * rate);
                }
            }
            """;

    @TempDir
    Path dir;

    private final Map<String, Process> servers = new HashMap<>();
    private int[] ports;

    private record Answer(ExitCode code, String out, String err) {}

    @AfterEach
    void stopServers() throws InterruptedException {
        for (Process server : servers.values()) server.destroyForcibly().waitFor();
    }

    @Test
    void theSameCommandFinishesABatchWhoseServersWereAllKilled() throws Exception {
        ports = TestPorts.free(6);
        startAll();
        for (int i = 0; i < 3; i++) legio("put", "positions", "p" + i, Integer.toString(100 * (i + 1)));
        compile();
        Path code = jar("shock.jar", "app/Shock.class");
        Path dependency = jar("amounts.jar", "app/Amounts.class");
        Path calls = Files.createDirectory(dir.resolve("calls"));
        Path gate = dir.resolve("gate");

        String copy = legio("batch", "freeze", "positions", "as=positions/v1");
        assertTrue(copy.startsWith("positions/v1 copy of positions entries=3 "), copy);
        assertEquals(copy, legio("batch", "freeze", "positions", "as=positions/v1"));

        refusals(code, dependency);

        String[] submit = {
            "batch",
            "submit",
            "closing",
            "app.Shock",
            "0",
            Integer.toString(END),
            "results-closing",
            "jar=" + code,
            "jar=" + dependency,
            "param.seed=42",
            "param.rate=0.5",
            "param.calls=" + calls,
            "param.gate=" + gate,
            "source=positions/v1",
            "--json"
        };
        var receipt = json(submit);
        assertTrue(receipt.get("created").getAsBoolean());
        legio("put", "positions", "p0", "9999");
        await("second segment", () -> {
            try (var noted = Files.list(calls)) {
                return noted.findAny().isPresent();
            }
        });
        var progress = json("batch", "status", "closing", "--json");
        assertEquals("RUNNING", progress.get("state").getAsString());
        assertEquals(SEGMENT, progress.get("saved").getAsInt());
        assertEquals(
                "PROTECTED",
                progress.getAsJsonObject("protection").get("margin").getAsString());
        String shown = legio("batch", "status", "closing");
        assertTrue(shown.contains("256 of 600 (42 %)") && shown.contains("on two disks"), shown);
        assertTrue(shown.endsWith("2 copies, 3 of 3 voters: one machine can stop"), shown);

        for (Process server : servers.values()) server.destroyForcibly();
        for (Process server : servers.values()) server.waitFor();
        Files.createFile(gate);
        startAll();

        var again = json(submit);
        assertFalse(again.get("created").getAsBoolean());
        assertEquals(receipt.get("definition"), again.get("definition"));
        assertEquals(receipt.get("acceptedAt"), again.get("acceptedAt"));
        await("end of the batch", () -> {
            String state =
                    json("batch", "status", "closing", "--json").get("state").getAsString();
            assertFalse(List.of("FAILED", "CANCELLED").contains(state), state);
            return state.equals("SUCCEEDED");
        });
        assertEquals("results-closing entries=" + END, legio("batch", "result", "closing"));
        String revision =
                json("batch", "open", "closing", "--json").get("revision").getAsString();
        int rows = 0;
        for (int from = 0; from < END; from += SEGMENT) {
            String page = legio("batch", "page", "closing", revision, "" + from, "" + SEGMENT, "--json");
            JsonArray values = JsonParser.parseString(page).getAsJsonArray();
            for (var value : values) {
                var row = value.getAsJsonObject();
                long index = row.get("index").getAsLong();
                assertEquals(rows++, index);
                long expected = (long) (100 * (index % 3 + 1) * (42 + index) * 0.5);
                assertEquals(Long.toString(expected), row.get("value").getAsString());
            }
        }
        assertEquals(END, rows);
        assertEquals("true", legio("batch", "remove", "closing"));

        servers.get("C").destroyForcibly().waitFor();
        await(
                "two members",
                () -> json("info", "--json").getAsJsonArray("members").size() == 2);
        submit[2] = "without-c";
        var absent = run(submit);
        assertEquals(ExitCode.SERVER, absent.code(), absent.out());
        assertTrue(absent.err().contains("HTTP 503") && absent.err().contains("voter"), absent.err());
    }

    private void refusals(Path code, Path dependency) throws Exception {
        String shock = "app.Shock";
        String[] parameters = {"param.seed=1", "param.rate=1", "param.calls=x", "param.gate=x"};
        refused("Unknown parameter sed", shock, code, dependency, "param.sed=1", parameters[1], parameters[2]);
        refused("Missing parameter gate", shock, code, dependency, parameters[0], parameters[1], parameters[2]);
        refused(
                "seed expects long, not",
                shock,
                code,
                dependency,
                "param.seed=many",
                "param.rate=1",
                "param.calls=x",
                "param.gate=x");
        refused("app.Absent is not in the frozen code", "app.Absent", code, dependency);
        refused("app.Amounts is not a record", "app.Amounts", code, dependency);
        refused(
                "snapshot positions/v2 is missing",
                shock,
                code,
                dependency,
                parameters[0],
                parameters[1],
                parameters[2],
                parameters[3],
                "source=positions/v2");
        var volatileMap = run(
                "batch",
                "submit",
                "refused",
                shock,
                "0",
                "9",
                "volatile",
                "jar=" + code,
                "jar=" + dependency,
                parameters[0],
                parameters[1],
                parameters[2],
                parameters[3]);
        assertEquals(ExitCode.SERVER, volatileMap.code());
        assertTrue(volatileMap.err().contains("volatile"), volatileMap.err());
        assertTrue(volatileMap.err().contains("HTTP 503"), volatileMap.err());

        // A changed map cannot take the name of an earlier copy.
        legio("put", "other", "k", "1");
        legio("batch", "freeze", "other", "as=other/v1");
        legio("put", "other", "k", "2");
        var changed = run("batch", "freeze", "other", "as=other/v1");
        assertTrue(changed.err().contains("HTTP 409"), changed.err());

        // The same routes answer a plain HTTP client, which needs the operator token.
        var uploaded = post("code", TOKEN, Files.readAllBytes(dependency));
        assertEquals(200, uploaded.statusCode(), uploaded.body());
        assertTrue(uploaded.body().matches("\\{\"code\":\"[0-9a-f]{64}\"}\n"), uploaded.body());
        assertEquals(
                401,
                post("freeze", null, "map=other&name=x".getBytes(StandardCharsets.UTF_8))
                        .statusCode());
        assertEquals(403, post("freeze", "reader-token-for-tests", new byte[0]).statusCode());
        assertEquals(400, post("code?sizes=3", TOKEN, new byte[5]).statusCode());
        assertEquals(400, post("code", TOKEN, new byte[5]).statusCode());
    }

    private void refused(String message, String type, Path code, Path dependency, String... options) {
        var words = new ArrayList<>(List.of("batch", "submit", "refused", type, "0", "9", "results-refused"));
        words.addAll(List.of("jar=" + code, "jar=" + dependency));
        words.addAll(List.of(options));
        var answer = run(words.toArray(String[]::new));
        assertEquals(ExitCode.SERVER, answer.code(), answer.out());
        assertTrue(answer.err().contains(message), answer.err());
    }

    private HttpResponse<String> post(String route, String token, byte[] body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(url() + "/batches/" + route))
                .timeout(Duration.ofSeconds(60))
                .POST(HttpRequest.BodyPublishers.ofByteArray(body));
        if (token != null) request.header("Authorization", "Bearer " + token);
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    private String url() {
        return "http://127.0.0.1:" + ports[3];
    }

    private Answer run(String... words) {
        return runOn(url(), words);
    }

    private static Answer runOn(String url, String... words) {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        var env = Map.of("LEGIO_SERVER", url, "LEGIO_TOKEN", TOKEN);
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

    private String legio(String... words) {
        var answer = run(words);
        assertEquals(ExitCode.OK, answer.code(), () -> String.join(" ", words) + ": " + answer.err());
        return answer.out();
    }

    private JsonObject json(String... words) {
        return JsonParser.parseString(legio(words)).getAsJsonObject();
    }

    private void compile() throws IOException {
        Path sources = Files.createDirectories(dir.resolve("src/app"));
        Files.writeString(sources.resolve("Shock.java"), FUNCTION);
        Files.writeString(sources.resolve("Amounts.java"), DEPENDENCY);
        var errors = new ByteArrayOutputStream();
        int status = ToolProvider.getSystemJavaCompiler()
                .run(
                        null,
                        null,
                        errors,
                        "-cp",
                        System.getProperty("java.class.path"),
                        "-d",
                        dir.resolve("classes").toString(),
                        sources.resolve("Shock.java").toString(),
                        sources.resolve("Amounts.java").toString());
        assertEquals(0, status, () -> errors.toString(StandardCharsets.UTF_8));
    }

    private Path jar(String name, String file) throws IOException {
        Path jar = dir.resolve(name);
        try (var out = new ZipOutputStream(Files.newOutputStream(jar))) {
            out.putNextEntry(new ZipEntry(file));
            Files.copy(dir.resolve("classes").resolve(file), out);
        }
        return jar;
    }

    /// Until every copy is complete: a request that needs two copies is refused before.
    private void startAll() throws Exception {
        for (int i = 0; i < VOTERS.size(); i++) servers.put(VOTERS.get(i), start(i));
        await("three members", () -> {
            for (String name : VOTERS)
                if (!servers.get(name).isAlive())
                    throw new AssertionError(name + " stopped: " + Files.readString(log(name)));
            for (int i = 0; i < VOTERS.size(); i++) {
                String url = "http://127.0.0.1:" + ports[3 + i];
                var info = runOn(url, "info", "--json");
                var persistence = runOn(url, "persistence", "--json");
                if (info.code() != ExitCode.OK || persistence.code() != ExitCode.OK) return false;
                var cluster = JsonParser.parseString(info.out()).getAsJsonObject();
                var phase = JsonParser.parseString(persistence.out()).getAsJsonObject();
                if (cluster.getAsJsonArray("members").size() != 3
                        || !cluster.get("redundancy").getAsString().equals("SAFE")
                        || !phase.get("phase").getAsString().equals("SERVING")) return false;
            }
            return true;
        });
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
        env.put("LEGIO_PERSISTENT_MAPS", "durable-objects*,results*");
        env.put("LEGIO_PERSISTENCE_SYNC", "always");
        env.put("LEGIO_BIND_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PUBLIC_ADDRESS", "127.0.0.1");
        env.put("LEGIO_PORT", Integer.toString(ports[index]));
        env.put("LEGIO_SEEDS", "127.0.0.1:" + ports[0] + ",127.0.0.1:" + ports[1] + ",127.0.0.1:" + ports[2]);
        env.put("LEGIO_MULTICAST", "false");
        env.put("LEGIO_BANNER", "false");
        env.put("LEGIO_UI", "false");
        env.put("LEGIO_HTTP_PORT", Integer.toString(ports[3 + index]));
        env.put("LEGIO_HTTP_TOKEN", TOKEN);
        env.put("LEGIO_HTTP_CLIENTS", "reader:reader-token-for-tests:read=positions");
        env.put("LEGIO_LOG_COLOR", "never");
        return builder.start();
    }
}
