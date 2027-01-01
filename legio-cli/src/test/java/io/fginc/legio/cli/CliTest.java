package io.fginc.legio.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.server.HttpApi;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.jline.terminal.impl.DumbTerminal;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The command against a real node and its HTTP API, in this JVM. */
class CliTest {

    private static final String CLUSTER = "cli-test-" + System.nanoTime();
    private static LegioNode legio;
    private static HttpApi open;
    private static HttpApi secured;

    @BeforeAll
    static void startNode() throws IOException {
        legio = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .clusterName(CLUSTER)
                .bindAddress("127.0.0.1")
                .port(TestPorts.one())
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .build());
        open = HttpApi.local(legio);
        secured = HttpApi.local(
                legio, "reader:reader-token-0123456789:read=prices\nwriter:writer-token-0123456789:rw=prices");
    }

    @AfterAll
    static void stopNode() {
        if (secured != null) secured.close();
        if (open != null) open.close();
        if (legio != null) legio.shutdown();
    }

    /** What one run printed and how it ended. */
    private record Run(ExitCode code, String out, String err) {}

    private static Run legio(HttpApi api, String stdin, Map<String, String> env, String... args) {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        var environment = new java.util.HashMap<>(env);
        if (api != null) environment.putIfAbsent("LEGIO_SERVER", "http://127.0.0.1:" + api.port());
        ExitCode code = new Cli(
                        environment,
                        new ByteArrayInputStream(stdin.getBytes(StandardCharsets.UTF_8)),
                        new PrintStream(out, true, StandardCharsets.UTF_8),
                        new PrintStream(err, true, StandardCharsets.UTF_8))
                .run(args);
        return new Run(code, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
    }

    private static Run legio(String... args) {
        return legio(open, "", Map.of(), args);
    }

    @Test
    void doctorReportsAMissingBackupOnTheSingleMemberAndProtectsCredentials() {
        Run result = legio("doctor");
        assertEquals(ExitCode.DEGRADED, result.code(), result.toString());
        assertEquals(5, result.code().code());
        assertTrue(result.out().contains("copies DEGRADED"));
        assertTrue(result.out().contains("at least 2 data members"));
        assertFalse(result.out().contains(CLUSTER));
        assertEquals("", result.err());
        var denied = legio(secured, "", Map.of("LEGIO_TOKEN", "secret-token"), "doctor", "--json");
        assertEquals(ExitCode.AUTH, denied.code());
        assertTrue(denied.out().contains("INCOMPLETE"));
        assertFalse(denied.toString().contains("secret-token"));
        var invalid = legio("--server", "http://secret-password@bad host", "doctor");
        assertEquals(ExitCode.USAGE, invalid.code());
        assertFalse(invalid.err().contains("secret-password"));
        assertEquals(ExitCode.USAGE, legio("doctor", "extra").code());
        assertTrue(legio("help", "doctor").out().contains("--json"));
    }

    @Test
    void backupIsRefusedByAServerWithoutBackupDirectory() {
        Run backup = legio("backup", "nightly");
        assertEquals(ExitCode.SERVER, backup.code());
        assertEquals("", backup.out());
        assertTrue(backup.err().startsWith("legio: HTTP 409: "), backup.err());
        assertTrue(backup.err().contains("LEGIO_BACKUP_DIR"), backup.err());
        assertEquals(ExitCode.SERVER, legio("restore", "nightly").code());
    }

    /// A server that answers `result` as legio-server does for a failed, a cancelled and an unfinished job.
    private static com.sun.net.httpserver.HttpServer jobResults() throws IOException {
        var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/portable/compute/result", ex -> {
            String id = io.fginc.legio.api.protocol.ServiceWire.parse(
                            new String(ex.getRequestBody().readAllBytes(), StandardCharsets.US_ASCII))
                    .getFirst();
            String error = id.equals("boom")
                    ? "Job failed: java.lang.IllegalStateException: boom"
                    : id.equals("stopped") ? "Job cancelled" : "Operation refused";
            byte[] body = ("{\"error\":\"" + error + "\"}").getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(409, body.length);
            try (var out = ex.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
        return server;
    }

    @Test
    void theJobStateTakesPrecedenceOverTheMessage() {
        try (var client = new HttpBackend(URI.create("http://127.0.0.1"), null)) {
            for (String state : List.of("FAILED", "CANCELLED")) {
                var response = new io.fginc.legio.nuntius.HttpStatusException(
                        409, "{\"error\":\"Aucun résultat\",\"jobState\":\"" + state + "\"}");
                var failure = client.describe(response);
                assertEquals(ExitCode.JOB_FAILED, failure.code());
                assertEquals("Aucun résultat", failure.message());
            }
            var other = new io.fginc.legio.nuntius.HttpStatusException(
                    409, "{\"error\":\"Job failed\",\"jobState\":\"RUNNING\"}");
            assertEquals(ExitCode.SERVER, client.describe(other).code());
        }
    }

    @Test
    void jobResultOfAFailedOrCancelledJobSaysTheJobFailedNotTheServer() throws IOException {
        var server = jobResults();
        try {
            var env = Map.of(
                    "LEGIO_SERVER", "http://127.0.0.1:" + server.getAddress().getPort());
            Run failed = legio(null, "", env, "job", "result", "boom");
            assertEquals(ExitCode.JOB_FAILED, failed.code(), failed.toString());
            assertEquals(6, failed.code().code());
            assertEquals("", failed.out());
            assertEquals("legio: Job failed: java.lang.IllegalStateException: boom\n", failed.err());
            assertEquals(
                    ExitCode.JOB_FAILED,
                    legio(null, "", env, "job", "result", "boom", "--json").code());
            Run cancelled = legio(null, "", env, "job", "result", "stopped");
            assertEquals(new Run(ExitCode.JOB_FAILED, "", "legio: Job cancelled\n"), cancelled);
            Run running = legio(null, "", env, "job", "result", "running");
            assertEquals(ExitCode.SERVER, running.code(), running.toString());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void putGetDelPrintOnlyTheValue() {
        assertEquals(new Run(ExitCode.OK, "", ""), legio("put", "cities", "FR", "Paris"));
        assertEquals("Paris", legio.<String, String>memberMap("cities").get("FR"));
        assertEquals(new Run(ExitCode.OK, "Paris\n", ""), legio("get", "cities", "FR"));
        assertEquals(new Run(ExitCode.OK, "", ""), legio("del", "cities", "FR"));
        assertEquals(new Run(ExitCode.ABSENT, "", ""), legio("get", "cities", "FR"));
        assertEquals(new Run(ExitCode.ABSENT, "", ""), legio("del", "cities", "FR"));
        assertEquals(1, ExitCode.ABSENT.code());
    }

    @Test
    void getEscapesControlsOnlyOnATerminal() throws Exception {
        String value = "été\\Tokyo\"\033[31m\007\r\n\t\177\u009b0m";
        legio.<String, String>memberMap("display").put("k", value);
        assertEquals(value + "\n", legio("get", "display", "k").out());
        try (var terminal = new DumbTerminal(
                        "test",
                        "xterm",
                        InputStream.nullInputStream(),
                        OutputStream.nullOutputStream(),
                        StandardCharsets.UTF_8);
                var backend = new HttpBackend(URI.create("http://127.0.0.1:" + open.port()), null)) {
            var lines = new ArrayList<String>();
            var session = new CommandSession(backend, lines::add, lines::add);
            session.terminal(terminal);
            assertEquals(ExitCode.OK, session.execute(List.of("get", "display", "k")));
            assertEquals(ExitCode.OK, session.execute(List.of("get", "display", "k", "--json")));
            String controls = "\\u001b[31m\\u0007\\u000d\\u000a\\u0009\\u007f\\u009b0m";
            assertEquals(List.of("été\\Tokyo\"" + controls, "\"été\\\\Tokyo\\\"" + controls + "\""), lines);
        }
    }

    @Test
    void theVersionBannerKeepsItsColorsOnATerminal() throws Exception {
        try (var terminal = new DumbTerminal(
                        "test",
                        "xterm",
                        InputStream.nullInputStream(),
                        OutputStream.nullOutputStream(),
                        StandardCharsets.UTF_8);
                var backend = new HttpBackend(URI.create("http://127.0.0.1:" + open.port()), null)) {
            var lines = new ArrayList<String>();
            var session = new CommandSession(backend, lines::add, lines::add);
            session.terminal(terminal);
            session.color();
            assertEquals(ExitCode.OK, session.execute(new Command.Version(), null));
            String banner = String.join("\n", lines);
            assertTrue(banner.contains("\u001b[1;33m"), banner);
            assertFalse(banner.contains("\\u001b"), banner);
        }
    }

    @Test
    void noStoredControlSequenceReachesATerminal() throws Exception {
        String value = "v\033]0;pwned\007\033[2J\u009b0m";
        legio.<String, String>memberMap("shown").put("k", value);
        legio.<String>memberQueue("shown-queue", 10).offer(value);
        legio.<String>memberQueue("shown-queue", 10).offer(value);
        legio.<String>memberSet("shown-set").add(value);
        LegioFiles.on(legio, "demo")
                .write("/shown.txt", new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8)));
        try (var terminal = new DumbTerminal(
                        "test",
                        "xterm",
                        InputStream.nullInputStream(),
                        OutputStream.nullOutputStream(),
                        StandardCharsets.UTF_8);
                var backend = new HttpBackend(URI.create("http://127.0.0.1:" + open.port()), null)) {
            var lines = new ArrayList<String>();
            var session = new CommandSession(backend, lines::add, lines::add);
            session.terminal(terminal);
            for (var command : List.of(
                    List.of("list", "shown"),
                    List.of("queue", "peek", "shown-queue", "--capacity", "10"),
                    List.of("queue", "poll", "shown-queue", "--capacity", "10"),
                    List.of("set", "list", "shown-set"),
                    List.of("cat", "/shown.txt", "--tree", "demo"))) {
                lines.clear();
                assertEquals(ExitCode.OK, session.execute(command), command + ": " + lines);
                String all = String.join("\n", lines);
                assertFalse(
                        all.chars().anyMatch(c -> Character.isISOControl(c) && c != '\n' && c != '\t'),
                        command + ": " + all);
                assertTrue(all.contains("pwned"), command + ": " + all);
            }
        }
    }

    @Test
    void keysAndValuesAreUtf8AndMayStartWithADash() {
        assertEquals(
                ExitCode.OK, legio("put", "villes", "été + /?", "Zürich – 東京").code());
        assertEquals("Zürich – 東京", legio.<String, String>memberMap("villes").get("été + /?"));
        assertEquals("Zürich – 東京\n", legio("get", "villes", "été + /?").out());
        assertEquals(ExitCode.OK, legio("put", "--", "villes", "-k", "-5").code());
        assertEquals("-5\n", legio("get", "--", "villes", "-k").out());
    }

    @Test
    void putDashReadsTheValueFromStandardInputLessOneFinalLineBreak() {
        assertEquals(
                ExitCode.OK,
                legio(open, "Paris\n", Map.of(), "put", "stdin", "a", "-").code());
        assertEquals("Paris", legio.<String, String>memberMap("stdin").get("a"));
        assertEquals(
                ExitCode.OK,
                legio(open, "two\nlines\r\n", Map.of(), "put", "stdin", "b", "-")
                        .code());
        assertEquals("two\nlines", legio.<String, String>memberMap("stdin").get("b"));
        assertEquals(
                ExitCode.OK,
                legio(open, "ends with LF\n\n", Map.of(), "put", "stdin", "c", "-")
                        .code());
        assertEquals("ends with LF\n", legio.<String, String>memberMap("stdin").get("c"));
        // get then put - copies a value unchanged, final line break included.
        String printed = legio("get", "stdin", "c").out();
        assertEquals(
                ExitCode.OK,
                legio(open, printed, Map.of(), "put", "stdin", "copy", "-").code());
        assertEquals("ends with LF\n", legio.<String, String>memberMap("stdin").get("copy"));
    }

    @Test
    void standardInputThatIsNotUtf8IsAUsageError() {
        var err = new ByteArrayOutputStream();
        ExitCode code = new Cli(
                        Map.of("LEGIO_SERVER", "http://127.0.0.1:" + open.port()),
                        new ByteArrayInputStream(new byte[] {(byte) 0xC3, (byte) 0x28}),
                        new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
                        new PrintStream(err, true, StandardCharsets.UTF_8))
                .run("put", "stdin", "bad", "-");
        assertEquals(ExitCode.USAGE, code);
        assertEquals(
                "legio: standard input is not UTF-8 text\nRun 'legio help' for usage.\n",
                err.toString(StandardCharsets.UTF_8));
        assertEquals(null, legio.<String, String>memberMap("stdin").get("bad"));
    }

    @Test
    void structuresValidateArgumentsBeforeSendingARequest() {
        for (String line : List.of(
                "queue poll jobs --wait=-1",
                "queue poll jobs --wait 301",
                "queue peek jobs --wait 1",
                "queue offer jobs",
                "queue size jobs extra",
                "queue poll jobs --capacity=0",
                "set list tags --capacity=1",
                "counter add c x",
                "counter add c 9223372036854775808",
                "topic publish x v --capacity -1",
                "topic subscribe x",
                "id x",
                "get m k --wait 2",
                "set add __legio.jobs x")) {
            assertEquals(
                    ExitCode.USAGE,
                    legio(null, "", Map.of("LEGIO_SERVER", "http://127.0.0.1:1"), line.split(" "))
                            .code(),
                    line);
        }
    }

    @Test
    void structuresRespectReadAndWriteGrants() {
        var reader = Map.of("LEGIO_TOKEN", "reader-token-0123456789");
        var writer = Map.of("LEGIO_TOKEN", "writer-token-0123456789");
        for (String line : List.of(
                "queue offer prices milk",
                "counter add prices -3",
                "set add prices fruit",
                "topic publish prices msg")) {
            assertEquals(
                    ExitCode.AUTH, legio(secured, "", reader, line.split(" ")).code(), line);
            assertEquals(
                    ExitCode.AUTH,
                    legio(secured, "", writer, line.replace("prices", "private").split(" "))
                            .code(),
                    line);
            assertEquals(
                    ExitCode.OK, legio(secured, "", writer, line.split(" ")).code(), line);
        }
        assertEquals(
                ExitCode.AUTH,
                legio(secured, "", reader, "queue", "poll", "prices").code());
        assertEquals(
                ExitCode.AUTH,
                legio(secured, "", reader, "set", "remove", "prices", "fruit").code());
        assertEquals(
                ExitCode.AUTH,
                legio(secured, "", reader, "queue", "size", "hidden").code());
        assertEquals(
                "-3\nfruit\n1\nmilk\n",
                legio(
                                secured,
                                "counter get prices\nset list prices\nqueue size prices\nqueue peek prices\n",
                                reader,
                                "shell")
                        .out());
        assertEquals(
                "milk\n", legio(secured, "", writer, "queue", "poll", "prices").out());
        assertEquals(ExitCode.AUTH, legio(secured, "", Map.of(), "id").code());
        assertEquals(ExitCode.OK, legio(secured, "", reader, "id").code());
    }

    @Test
    void queueDistinguishesEmptyStringsTimeoutsAndCapacityErrors() {
        String q = "été /+?";
        assertEquals(new Run(ExitCode.ABSENT, "null\n", ""), legio("queue", "poll", q, "--json", "--capacity=1"));
        assertEquals("true\n", legio("queue", "offer", q, "", "--capacity=1").out());
        assertEquals("false\n", legio("queue", "offer", q, "x", "--capacity=1").out());
        assertEquals(ExitCode.SERVER, legio("queue", "poll", q, "--capacity=2").code());
        assertEquals(
                "\"\"\n", legio("queue", "peek", q, "--capacity=1", "--json").out());
        assertEquals(new Run(ExitCode.OK, "\n", ""), legio("queue", "poll", q, "--capacity=1"));
        assertEquals(new Run(ExitCode.ABSENT, "", ""), legio("queue", "peek", q, "--capacity=1"));
        assertEquals("true\n", legio("queue", "offer", q, "x\n", "--capacity=1").out());
        assertEquals("x\n\n", legio("queue", "poll", q, "--capacity=1").out());
    }

    @Test
    void infoPrintsTheTableOrTheJson() {
        Run text = legio("info");
        assertEquals(ExitCode.OK, text.code());
        assertTrue(text.out().startsWith("Cluster '" + CLUSTER + "'"), text.out());
        Run json = legio("info", "--json");
        assertEquals(ExitCode.OK, json.code());
        assertTrue(
                json.out().startsWith("{")
                        && json.out().contains(CLUSTER)
                        && json.out().endsWith("}\n"),
                json.out());
    }

    @Test
    void appsListsAndUndeployRemovesApplications() {
        assertEquals(new Run(ExitCode.OK, "", ""), legio("apps"));
        assertEquals(new Run(ExitCode.OK, "{\"applications\":[]}\n", ""), legio("apps", "--json"));
        assertTrue(legio.applications().deploy("cli-tools-v1", Map.of("tools.Marker", new byte[] {1, 2})));
        Run apps = legio("apps");
        assertEquals(ExitCode.OK, apps.code());
        List<String> lines = apps.out().lines().toList();
        assertEquals(2, lines.size(), apps.out());
        assertTrue(lines.get(0).matches("ID +CLASSES +BYTES +DEPLOYED"), lines.get(0));
        assertTrue(lines.get(1).matches("cli-tools-v1 +1 +2 +20\\S+Z"), lines.get(1));
        assertTrue(legio("apps", "--json").out().contains("\"id\":\"cli-tools-v1\""));
        assertEquals(new Run(ExitCode.OK, "", ""), legio("undeploy", "cli-tools-v1"));
        assertEquals(new Run(ExitCode.ABSENT, "", ""), legio("undeploy", "cli-tools-v1"));
        assertEquals(List.of(), legio.applications().list());
    }

    @Test
    void helpAndVersionNeedNoServer() {
        Run help = legio(null, "", Map.of("LEGIO_SERVER", "http://127.0.0.1:1"), "help");
        assertEquals(new Run(ExitCode.OK, Cli.HELP, ""), help);
        assertTrue(help.out().contains("6 job failed or was cancelled"));
        assertTrue(help.out().contains("7 invalid workflow file or values"));
        Run version = legio(null, "", Map.of(), "--version");
        assertEquals(ExitCode.OK, version.code());
        String first = version.out().lines().findFirst().orElseThrow();
        assertTrue(first.matches("legio \\d+\\.\\d+\\.\\d+(-SNAPSHOT|-RC[1-9]\\d*)?"), version.out());
        assertTrue(version.out().contains("S P Q R"), version.out());
        assertTrue(version.out().contains("\n|   built    20"), version.out());
        assertTrue(version.out().contains("\n|   runtime  JVM, Java "), version.out());
        assertFalse(version.out().contains("\u001b"), version.out());
    }

    @Test
    void usageErrorsExitWithTwoOnStandardError() {
        assertEquals(new Run(ExitCode.OK, "", ""), legio());
        assertEquals(ExitCode.USAGE, legio("get", "m").code());
        assertEquals(2, ExitCode.USAGE.code());
    }

    @Test
    void anUnreachableServerExitsWithThree() throws IOException {
        int closed = TestPorts.one();
        Run run = legio(null, "", Map.of(), "--server", "http://127.0.0.1:" + closed, "get", "m", "k");
        assertEquals(ExitCode.SERVER, run.code());
        assertEquals("", run.out());
        assertEquals("legio: cannot reach http://127.0.0.1:" + closed + ": connection refused\n", run.err());
        assertEquals(3, ExitCode.SERVER.code());
    }

    @Test
    void theTokenCanComeFromAFileAndIsNeverSentInClearToAnotherMachineSilently(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        var file = dir.resolve("token");
        java.nio.file.Files.writeString(file, "reader-token-0123456789\n");
        var fromFile = Map.of("LEGIO_TOKEN_FILE", file.toString());
        assertEquals(
                ExitCode.ABSENT,
                legio(
                                secured,
                                "",
                                Map.of("LEGIO_TOKEN", "wrong-token-0123456789"),
                                "--token-file",
                                file.toString(),
                                "get",
                                "prices",
                                "nothing")
                        .code());
        assertEquals(
                ExitCode.USAGE,
                legio(secured, "", Map.of(), "--token=x", "--token-file=y", "info")
                        .code());
        // The reader's token was sent: its write is forbidden (403), not unauthenticated (401).
        assertTrue(
                legio(secured, "", fromFile, "put", "prices", "tea", "3").err().startsWith("legio: HTTP 403"));
        assertEquals(
                ExitCode.ABSENT,
                legio(secured, "", fromFile, "get", "prices", "nothing").code());
        Run unreadable = legio(
                secured, "", Map.of("LEGIO_TOKEN_FILE", dir.resolve("missing").toString()), "info");
        assertEquals(ExitCode.USAGE, unreadable.code());
        assertTrue(unreadable.err().contains("LEGIO_TOKEN_FILE"), unreadable.err());

        assertEquals(
                "", legio(secured, "", fromFile, "get", "prices", "nothing").err());
        assertTrue(Cli.clearToAnotherMachine(java.net.URI.create("http://legio.example:8080")));
        assertTrue(Cli.clearToAnotherMachine(java.net.URI.create("http://10.0.0.5:8080")));
        assertFalse(Cli.clearToAnotherMachine(java.net.URI.create("https://legio.example:8443")));
        assertFalse(Cli.clearToAnotherMachine(java.net.URI.create("http://localhost:8080")));
        assertFalse(Cli.clearToAnotherMachine(java.net.URI.create("http://[::1]:8080")));
        Run remote = legio(null, "", Map.of("LEGIO_SERVER", "http://legio.invalid:9", "LEGIO_TOKEN", "x"), "info");
        assertTrue(
                remote.err().startsWith("legio: warning: the token goes unencrypted to legio.invalid"), remote.err());
    }

    @Test
    void aRefusedTokenExitsWithFour() {
        Run missing = legio(secured, "", Map.of(), "get", "prices", "bread");
        assertEquals(ExitCode.AUTH, missing.code());
        assertTrue(missing.err().startsWith("legio: HTTP 401"), missing.err());
        assertTrue(missing.err().endsWith(" (set --token or LEGIO_TOKEN)\n"), missing.err());
        assertEquals(
                ExitCode.AUTH,
                legio(secured, "", Map.of(), "--token", "wrong", "info").code());

        var writer = Map.of("LEGIO_TOKEN", "writer-token-0123456789");
        var reader = Map.of("LEGIO_TOKEN", "reader-token-0123456789");
        assertEquals(
                ExitCode.OK,
                legio(secured, "", writer, "put", "prices", "bread", "2").code());
        assertEquals(new Run(ExitCode.OK, "2\n", ""), legio(secured, "", reader, "get", "prices", "bread"));
        Run forbidden = legio(secured, "", reader, "put", "prices", "bread", "10");
        assertEquals(ExitCode.AUTH, forbidden.code());
        assertTrue(forbidden.err().startsWith("legio: HTTP 403"), forbidden.err());
        assertEquals("2", legio.<String, String>memberMap("prices").get("bread"));
        // The --token option wins over LEGIO_TOKEN; info needs the operator token.
        assertEquals(
                ExitCode.OK,
                legio(secured, "", reader, "--token", "writer-token-0123456789", "del", "prices", "bread")
                        .code());
        assertEquals(ExitCode.AUTH, legio(secured, "", writer, "info").code());
        assertEquals(ExitCode.AUTH, legio(secured, "", writer, "apps").code());
        assertEquals(
                ExitCode.AUTH, legio(secured, "", writer, "undeploy", "any").code());
        assertEquals(4, ExitCode.AUTH.code());
    }

    @Test
    void shellUsesOneMapUntilChangedAndAnExplicitMapDoesNotChangeThePrompt() {
        String script = """
                use cities
                put CA "New  York"
                put capitals CA Ottawa
                get capitals CA
                get CA
                del CA
                use capitals
                get CA
                exit
                del CA
                """;
        Run expected = new Run(ExitCode.OK, "Ottawa\nNew  York\nOttawa\n", "");
        assertEquals(expected, legio(open, script, Map.of()));
        assertEquals(expected, legio(open, script, Map.of(), "shell"));
        assertEquals("Ottawa\n", legio("get", "capitals", "CA").out());
        assertEquals(new Run(ExitCode.ABSENT, "", ""), legio(open, "get cities CA\n\n", Map.of()));
    }

    @Test
    void aShellNeverConsumesFollowingCommandsAsValuesOrChangesCredentials() {
        Run run = legio(secured, """
                use prices
                put tea 4
                put tea -
                --token wrong get tea
                --server http://localhost get tea
                get tea
                """, Map.of(), "--token=writer-token-0123456789", "shell");
        assertEquals(ExitCode.OK, run.code());
        assertEquals("4\n", run.out());
        assertTrue(run.err().contains("put - requires a single command"));
        assertTrue(run.err().contains("set --token when starting legio"));
        assertTrue(run.err().contains("set --server when starting legio"));
    }

    @Test
    void promptAndCompletionRespectSelectionAndReaderPermissions() {
        legio.memberMap("prices").put("milk", "1");
        legio.memberMap("hidden").put("note", "secret");
        URI server = URI.create("http://127.0.0.1:" + secured.port());
        try (var backend = new HttpBackend(server, "reader-token-0123456789");
                var refused = new HttpBackend(server, "unknown")) {
            var session = new CommandSession(backend, line -> {}, line -> {});
            assertEquals("legio> ", session.prompt());
            assertTrue(session.complete(List.of(""), 0).containsAll(List.of("put", "get", "use", "quit")));
            assertEquals(List.of("prices"), session.complete(List.of("use", ""), 1));
            assertEquals(List.of("prices"), session.complete(List.of("put", ""), 1));
            assertEquals(List.of(), session.complete(List.of("put", "prices", ""), 2));
            assertEquals(ExitCode.OK, session.execute(List.of("use", "prices")));
            assertEquals("legio:prices> ", session.prompt());
            assertEquals(ExitCode.USAGE, session.execute(List.of("use", "bad\033name")));
            assertEquals(ExitCode.AUTH, session.execute(List.of("get", "hidden", "note")));
            assertEquals("legio:prices> ", session.prompt());
            assertEquals(ExitCode.OK, session.execute(List.of("get", "milk")));
            var other = new CommandSession(refused, line -> {}, line -> {});
            assertEquals(List.of(), other.completeMaps());
            assertEquals("legio> ", other.prompt());
        }
    }

    @Test
    void grantsCoverBothKindsOfMapsAndClearRequiresTheOperator() {
        var reader = Map.of("LEGIO_TOKEN", "reader-token-0123456789");
        var writer = Map.of("LEGIO_TOKEN", "writer-token-0123456789");
        legio.memberMap("private").put("hidden", "secret");
        for (String option : List.of("--json", "--replicated")) {
            assertEquals(
                    ExitCode.OK,
                    legio(secured, "", writer, "put", "prices", "test", "2", option)
                            .code());
            assertEquals(
                    ExitCode.AUTH,
                    legio(secured, "", reader, "put", "prices", "test", "3", option)
                            .code());
            assertEquals(
                    ExitCode.AUTH,
                    legio(secured, "", writer, "clear", "prices", option).code());
            assertEquals(
                    ExitCode.AUTH,
                    legio(secured, "", writer, "list", "private", option).code());
            assertEquals(
                    "true\n",
                    legio(secured, "", reader, "contains", "prices", "test", option)
                            .out());
        }
        for (String command : List.of("replace", "putIfAbsent")) {
            assertEquals(
                    ExitCode.AUTH,
                    legio(secured, "", reader, command, "prices", "test", "3").code());
            assertEquals(
                    ExitCode.AUTH,
                    legio(secured, "", writer, command, "private", "a", "b").code());
        }
        assertEquals("2\n", legio(secured, "", reader, "get", "prices", "test").out());
        String listing = legio(secured, "", reader, "maps", "--json").out();
        assertTrue(listing.contains("\"name\":\"prices\"") && !listing.contains("private"), listing);
        assertEquals(
                ExitCode.AUTH, legio(secured, "", reader, "stats", "private").code());
        assertEquals(
                ExitCode.AUTH, legio(secured, "", reader, "size", "private").code());
        legio.memberMap("prices").remove("test");
    }

    @Test
    void conditionalWritesAndPagesPreserveTheExactMapAndKey() {
        String map = "été/a + b", key = "a?+ /\\\"";
        assertEquals("true\n", legio("putIfAbsent", map, key, "a\nb").out());
        assertEquals("false\n", legio("putIfAbsent", map, key, "x").out());
        assertEquals("\"a\\u000ab\"\n", legio("get", map, key, "--json").out());
        assertEquals(
                "{\"matched\":1,\"offset\":0,\"limit\":50,\"keys\":[\"a?+ /\\\\\\\"\"]}\n",
                legio("keys", map, key, "--json").out());
        assertTrue(legio("list", map, "--json").out().contains("\"value\":\"a\\nb\""));
        assertEquals("false\n", legio("replace", map, "missing", "x").out());
        assertEquals("true\n", legio("replace", map, key, "x").out());
        assertEquals("x\n", legio("get", map, key).out());
        assertEquals(new Run(ExitCode.ABSENT, "null\n", ""), legio("get", map, "missing", "--json"));
    }

    @Test
    void consistencyIsNotSilentlyDroppedOrKeptForTheNextCommand() {
        assertEquals(
                "true\n",
                legio("putIfAbsent", "one", "a", "b", "--consistency=ONE").out());
        for (String command : List.of("get", "contains")) {
            assertEquals(
                    ExitCode.SERVER,
                    legio(command, "one", "a", "--consistency=ALL").code());
        }
        assertEquals("b\n", legio("get", "one", "a").out());
    }
}
