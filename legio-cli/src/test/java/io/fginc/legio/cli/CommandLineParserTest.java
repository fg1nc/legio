package io.fginc.legio.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.operations.DurableForm;
import io.fginc.legio.operations.DurableSubmissions;
import java.net.URI;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CommandLineParserTest {
    @Test
    void batchCommandsRequireRevisionForWritesAndPages() throws Exception {
        parse("batch", "open", "run", "--json");
        parse("batch", "page", "run", "revision", "100", "20");
        error("batch", "page", "run", "100", "20");
        for (String action : List.of("pause", "resume", "cancel")) {
            error("batch", action, "run");
            parse("batch", action, "run", "revision");
        }
    }

    @Test
    void aDurableBatchIsCheckedBeforeItsJarsAreSent() throws Exception {
        String[] words = {"batch", "submit", "run", "app.Shock", "0", "9", "out", "jar=a.jar"};
        var plain = (Command.SubmitBatch) parse(words).command();
        assertEquals(List.of(java.nio.file.Path.of("a.jar")), plain.jars());
        assertEquals(DurableSubmissions.Limits.DEFAULT, plain.request().limits());
        var full = (Command.SubmitBatch) parse(with(
                        words,
                        "jar=b.jar",
                        "param.x=a=b",
                        "param.y=-3",
                        "source=s1",
                        "source=s2",
                        "read=B,C",
                        "control=B",
                        "retain-ms=5000",
                        "packets=2",
                        "bytes=3000",
                        "packet-bytes=100",
                        "--json"))
                .command();
        assertTrue(full.json());
        assertEquals(2, full.jars().size());
        var request = full.request();
        assertEquals(Map.of("x", "a=b", "y", "-3"), request.parameters());
        assertEquals(List.of("s1", "s2"), request.sources());
        assertEquals(List.of("B", "C"), request.readers());
        assertEquals(List.of("B"), request.controllers());
        assertEquals(5000, request.retention().toMillis());
        assertEquals(new DurableSubmissions.Limits(2, 3000, 100), request.limits());
        assertEquals(request, DurableForm.request(DurableForm.parse(DurableForm.encode(request))));

        for (String wrong : List.of("jars=b.jar", "param.=1", "x", "=1", "read=B,", "packets=many", "code=1", "id=2"))
            error(with(words, wrong));
        error(with(words, "param.x=1", "param.x=2"));
        error("batch", "submit", "run", "app.Shock", "9", "0", "out", "jar=a.jar");
        error("batch", "submit", "run", "app.Shock", "0", "9", "out", "param.x=1");
        error("batch", "submit", "run", "app.Shock", "0", "9", "out");
        parse("batch", "freeze", "positions", "as=positions/v1");
        error("batch", "freeze", "positions", "positions/v1");
        error("batch", "freeze", "positions", "as=");
    }

    @Test
    void workflowCommandsReadTheValuesOfTheParameters() throws Exception {
        var submit = (Command.SendWorkflow)
                parse("workflow", "submit", "ventes.yaml", "day=2026-12-31", "filter=a=b", "note=", "--json")
                        .command();
        assertTrue(submit.submit() && submit.json());
        assertEquals(Map.of("day", "2026-12-31", "filter", "a=b", "note", ""), submit.values());
        parse("workflow", "check", "ventes.yaml");
        parse("workflow", "status", "ventes-2026-12-31");
        error("workflow", "check");
        error("workflow", "status");
        error("workflow", "submit", "ventes.yaml", "2026-12-31");
        error("workflow", "submit", "ventes.yaml", "day=1", "day=2");
    }

    private static String[] with(String[] words, String... more) {
        return java.util.stream.Stream.concat(java.util.Arrays.stream(words), java.util.Arrays.stream(more))
                .toArray(String[]::new);
    }

    @Test
    void logTargetsOneGenerationOrAllVisibleMembers() throws Exception {
        error("log", "debug", "io.fginc.legio");
        error("log", "debug", "stream", "--for", "0s");
        error("log", "reset", "--for", "10m");
        var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/";
        var changes = new java.util.concurrent.ConcurrentLinkedQueue<String>();
        server.createContext("/cluster/logs", exchange -> {
            String query = exchange.getRequestURI().getQuery();
            String body;
            if (query == null)
                body = "a1\t1\tlocal\nb2\t2\t" + url
                        + "\nc3\t3\thttps://unknown.example/\nd4\t4\thttp://127.0.0.1:0/\ne5\t5\t";
            else {
                if (exchange.getRequestMethod().equals("POST")
                        && "Bearer secret".equals(exchange.getRequestHeaders().getFirst("Authorization")))
                    changes.add(query);
                body = "partition=DEBUG";
            }
            byte[] data = body.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, data.length);
            try (var out = exchange.getResponseBody()) {
                out.write(data);
            }
        });
        server.start();
        try (var client = new HttpBackend(
                URI.create(url), "secret", Map.of("LEGIO_MAINTENANCE_SERVERS", url + ",http://127.0.0.1:0/"))) {
            var single = (Command.Request)
                    parse("log", "debug", "stream", "--member", "b").command();
            single.operation().run(client);
            assertEquals(List.of("member=b2@2&level=debug&domain=stream&seconds=600"), List.copyOf(changes));
            changes.clear();
            var all = (Command.Request)
                    parse("log", "debug", "partition", "--for", "2m").command();
            String result = all.operation().run(client);
            assertTrue(result.contains("c3@3 untrusted"), result);
            assertTrue(result.contains("d4@4 unavailable"), result);
            assertTrue(result.contains("e5@5 unsupported"), result);
            assertEquals(2, changes.size());
            assertTrue(changes.stream().allMatch(q -> q.endsWith("&seconds=120")));
        } finally {
            server.stop(0);
        }
    }

    private static Invocation parse(Map<String, String> env, String... args) throws UsageException {
        return CommandLineParser.parse(List.of(args), env);
    }

    private static Invocation parse(String... args) throws UsageException {
        return parse(Map.of(), args);
    }

    private static String error(String... args) {
        return assertThrows(UsageException.class, () -> parse(args)).getMessage();
    }

    @Test
    void maintenanceCommandsRequireIdentityForEveryChange() throws Exception {
        parse("maintenance", "status");
        parse("maintenance", "status", "target", "--json");
        for (String action : List.of("preview", "start", "resume", "stop", "restart")) {
            parse("maintenance", action, "target", "123");
            error("maintenance", action);
            error("maintenance", action, "target");
            error("maintenance", action, "target", "abc");
        }
        error("maintenance", "force", "target", "123");
        parse("maintenance", "restart", "target", "123", "--heap=8g");
        parse("maintenance", "restart", "target", "123", "--heap", "512m", "--json");
        for (String size : List.of("", "8", "8t", "-1g", "0g", "8g -XX:+UseZGC"))
            error("maintenance", "restart", "target", "123", "--heap=" + size);
        error("maintenance", "stop", "target", "123", "--heap=8g");
    }

    @Test
    void neverForwardAnOperatorTokenToAnUntrustedMember() {
        var env = Map.of(
                "LEGIO_TOKEN", "secret", "LEGIO_MAINTENANCE_SERVERS", "https://trusted.example,http://lan.example");
        for (String url :
                List.of("https://trusted.example.evil/", "http://lan.example/", "https://trusted.example@elsewhere/")) {
            for (String action : List.of("preview", "start", "stop", "restart", "resume")) {
                var error = assertThrows(
                        java.io.IOException.class, () -> LegioClient.maintenance(env, url, "id@1", action, null, true));
                assertTrue(error.getMessage().contains("HTTPS")
                        || error.getMessage().contains("trusted"));
            }
        }
        assertThrows(
                java.io.IOException.class,
                () -> LegioClient.maintenance(env, "https://trusted.example/", "id@1", "force", null, false));
    }

    @Test
    void theCommandsAndTheirArguments() throws Exception {
        assertEquals(
                new Command.Put(new LegioClient.Target("cities", false, null), "FR", "Paris", null, false),
                parse("put", "cities", "FR", "Paris").command());
        assertEquals(
                new Command.Put(new LegioClient.Target("cities", false, null), "FR", null, null, false),
                parse("put", "cities", "FR", "-").command());
        assertEquals(
                new Command.Get(new LegioClient.Target("cities", false, null), "FR", false),
                parse("get", "cities", "FR").command());
        assertEquals(
                new Command.Del(new LegioClient.Target("cities", false, null), "FR", false),
                parse("del", "cities", "FR").command());
        assertEquals(new Command.Info(false), parse("info").command());
        assertEquals(new Command.Info(true), parse("info", "--json").command());
        assertEquals(new Command.Apps(false), parse("apps").command());
        assertEquals(new Command.Apps(true), parse("--json", "apps").command());
        assertEquals(
                new Command.Undeploy("billing-v1"),
                parse("undeploy", "billing-v1").command());
        assertEquals(new Command.Backup(null), parse("backup").command());
        assertEquals(new Command.Backup("nightly"), parse("backup", "nightly").command());
        assertEquals(new Command.Restore("nightly"), parse("restore", "nightly").command());
        assertEquals(new Command.Help(), parse("help").command());
        assertEquals(new Command.Help(), parse("-h").command());
        assertEquals(new Command.Help("get"), parse("get", "--help").command());
        assertEquals(new Command.Version(), parse("--version").command());
        assertEquals(new Command.Version(), parse("-V").command());
    }

    @Test
    void theServerComesFromTheOptionThenTheEnvironmentThenTheDefault() throws Exception {
        var env = Map.of("LEGIO_SERVER", "http://env:9000", "LEGIO_TOKEN", "env-token");
        assertEquals(URI.create("http://localhost:8080"), parse("info").server());
        assertNull(parse("info").token());
        assertEquals(URI.create("http://env:9000"), parse(env, "info").server());
        assertEquals("env-token", parse(env, "info").token());
        Invocation explicit = parse(env, "--server", "https://a:1", "info", "--token=t");
        assertEquals(URI.create("https://a:1"), explicit.server());
        assertEquals("t", explicit.token());
        assertEquals(
                URI.create("http://b:2"),
                parse(env, "get", "m", "k", "--server=http://b:2").server());
        // An empty variable counts as unset.
        Invocation empty = parse(Map.of("LEGIO_SERVER", "", "LEGIO_TOKEN", ""), "info");
        assertEquals(URI.create(CommandLineParser.DEFAULT_SERVER), empty.server());
        assertNull(empty.token());
    }

    @Test
    void doubleDashEndsTheOptions() throws Exception {
        assertEquals(
                new Command.Put(new LegioClient.Target("m", false, null), "-k", "--json", null, false),
                parse("put", "--", "m", "-k", "--json").command());
        assertEquals(
                new Command.Get(new LegioClient.Target("m", false, null), "--", false),
                parse("get", "m", "--", "--").command());
        assertEquals("unknown option -5", error("put", "m", "k", "-5"));
    }

    @Test
    void emptyInvocationStartsAShellAndOnlyShellCommandsUseTheSelection() throws Exception {
        assertEquals(new Command.Shell(), parse().command());
        assertEquals(new Command.Shell(), parse("--server", "http://h:1").command());
        assertEquals(new Command.Shell(), parse("shell").command());
        assertEquals(new Command.Help("get"), parse("help", "get").command());
        assertEquals(
                new Command.Get(new LegioClient.Target("old", false, null), "A", false),
                CommandLineParser.local(List.of("get", "A"), true, "old"));
        assertEquals(
                new Command.Get(new LegioClient.Target("new", false, null), "A", false),
                CommandLineParser.local(List.of("get", "new", "A"), true, "old"));
        assertEquals(new Command.Info(true), parse("info", "-c", "--json").command());
        assertEquals("--cluster does not apply to get", error("get", "m", "k", "--cluster"));
    }

    @Test
    void usageErrorsSayWhatIsWrong() {
        assertEquals("missing command", error("--json"));
        assertEquals("use requires a shell", error("use", "orders"));
        assertEquals("usage: legio shell", error("shell", "more"));
        assertEquals("usage: legio list <map> [filter]", error("list"));
        assertEquals("unknown option --verbose", error("--verbose", "info"));
        assertEquals("usage: legio put <map> <key> <value>", error("put", "m", "k"));
        assertEquals("usage: legio get <map> <key>", error("get", "m"));
        assertEquals("usage: legio del <map> <key>", error("del", "m", "k", "v"));
        assertEquals("usage: legio info", error("info", "x"));
        assertEquals("usage: legio help [command]", error("help", "put", "extra"));
        assertEquals("empty map name", error("get", "", "k"));
        assertEquals("reserved map name", error("clear", "__legio.files"));
        assertEquals("empty key", error("put", "m", "", "v"));
        assertEquals("--json does not apply to shell", error("shell", "--json"));
        assertEquals("usage: legio undeploy <id>", error("undeploy"));
        assertEquals("usage: legio apps [list | deploy <jar> [id] | remove <id>]", error("apps", "x"));
        assertEquals("empty application id", error("undeploy", ""));
        assertEquals("usage: legio restore <name>", error("restore"));
        assertEquals("usage: legio backup [name]", error("backup", "a", "b"));
        assertEquals("empty backup name", error("backup", ""));
        assertEquals("--server needs a value", error("info", "--server"));
        assertEquals("--token needs a value", error("info", "--token"));
        assertEquals("option '--json' should be specified without 'yes' parameter", error("info", "--json=yes"));
        assertEquals(
                "invalid server URL localhost:8080 (expected http://host:port or https://...)",
                error("--server", "localhost:8080", "info"));
        assertEquals(
                "invalid server URL ftp://h/ (expected http://host:port or https://...)",
                error("--server=ftp://h/", "info"));
    }

    @Test
    void optionsAreValidatedForEachMapOperation() throws Exception {
        for (String line : List.of(
                "put m k v --ttl=-1",
                "put m k v --ttl=2147483648",
                "size m --ttl 2",
                "get m k --consistency=unknown",
                "stats m --consistency ALL",
                "list m --limit 0",
                "keys m --limit=501",
                "keys m --offset=-1",
                "clear m --limit=1",
                "get m k --replicated --consistency ONE",
                "put m k v --replicated --ttl=0",
                "replace m k v --replicated",
                "maps --replicated",
                "info --offset 0")) {
            assertThrows(UsageException.class, () -> parse(line.split(" ")), line);
        }
        assertEquals(
                new Command.Put(new LegioClient.Target("m", false, "QUORUM"), "k", "v", 0L, true),
                parse("--ttl=0", "put", "m", "k", "v", "--consistency", "quorum", "--json")
                        .command());
        assertEquals(
                new Command.Page(new LegioClient.Target("other", false, null), true, "", 0, 50, false),
                CommandLineParser.local(List.of("keys", "other"), true, "m"));
    }

    @Test
    void anOptionIsNotTheValueOfAnotherAndOnlyAnIncrementMayBeNegative() throws Exception {
        assertEquals("--tree needs a value", error("ls", "--tree", "--json"));
        assertEquals("unknown option --tokn", error("--tokn=secret", "info"));
        parse("counter", "add", "visits", "-5");
        assertEquals("unknown option -5", error("set", "add", "tags", "-5"));
        parse("set", "add", "--", "tags", "-5");
        parse("query", "orders", "true", "--select", "id");
        error("query", "orders", "true", "--select", "id", "--select", "name");
        assertEquals(
                new Command.Put(new LegioClient.Target("m", false, null), "@k", "${user.home}", null, false),
                parse("put", "m", "@k", "${user.home}").command());
    }

    @Test
    void theTableGivesTheHelpTheUsageAndTheCompletion() throws Exception {
        assertEquals("""
                Usage:
                  legio queue offer <name> <value>
                  legio queue poll|peek|size <name>
                FIFO. Only poll accepts --wait
                      --capacity=<n>     Capacity chosen when the structure was created
                      --json             JSON output
                      --wait=<seconds>   Wait for an element""", Commands.topic("queue"));
        assertEquals("usage: legio queue poll <name>", error("queue", "poll"));
        assertEquals("usage: legio queue offer <name> <value> | poll|peek|size <name>", error("queue", "drain", "q"));
        assertEquals("--wait does not apply to queue peek", error("queue", "peek", "q", "--wait=1"));
        assertEquals(List.of("offer", "poll", "peek", "size"), Commands.complete("queue"));
        assertEquals(List.of("list", "deploy", "remove", "--json"), Commands.complete("apps"));
        for (String name : Commands.NAMES) assertTrue(Commands.topic(name).startsWith("Usage:\n  legio " + name));
    }
}
