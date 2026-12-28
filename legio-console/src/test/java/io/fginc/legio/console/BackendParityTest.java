package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.cli.Cli;
import io.fginc.legio.cli.ExitCode;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.server.HttpApi;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Both launchers read the same live data, through HTTP or directly on the node. */
class BackendParityTest {
    @Test
    void doctorChecksTheSameHealthyNodeThroughBothLaunchers() throws Exception {
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("doctor-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .port(TestPorts.one())
                        .multicast(false)
                        .backupCount(0)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            var screen = new Captured();
            var local = screen.compute(node);
            assertTrue(local.complete(List.of("doctor", ""), 1).contains("--json"));
            for (String line : List.of("doctor", "doctor --json")) {
                screen.clear();
                assertEquals(0, local.execute(line), screen.lines().toString());
                String expected = String.join("\n", screen.lines()) + "\n";
                assertTrue(expected.contains("OK"), expected);
                assertEquals(expected, http(api, "", line.split(" ")));
                assertEquals(expected, http(api, line + "\n", "shell"));
            }
        }
    }

    @Test
    void structuresShareStateAcrossBothShellsAndSingleCommands() throws Exception {
        int port = TestPorts.one();
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("structures-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(port)
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            var screen = new Captured();
            var local = screen.compute(node);
            assertEquals(0, local.execute("counter add views 8"));
            assertEquals("8", screen.last());
            assertEquals("5\n", http(api, "", "counter", "add", "views", "-3"));
            assertEquals("true\ntrue\n", http(api, "set add tags z\nset add tags a\n"));
            assertEquals(0, local.execute("set add tags a"));
            assertEquals("false", screen.last());
            assertEquals("[\"a\",\"z\"]\n", http(api, "", "set", "list", "tags", "--json"));
            assertEquals(0, local.execute("queue offer jobs \"a b\""));
            assertEquals("true", screen.last());
            for (String line : List.of(
                    "counter get views",
                    "counter get views --json",
                    "set list tags",
                    "set list tags --json",
                    "queue size jobs",
                    "queue peek jobs",
                    "queue peek jobs --json")) {
                screen.clear();
                assertEquals(0, local.execute(line), line);
                String expected = String.join("\n", screen.lines()) + "\n";
                assertEquals(expected, http(api, "", line.split(" ")), line);
                assertEquals(expected, http(api, line + "\n", "shell"), line);
            }
            assertEquals(0, local.execute("set remove tags z"));
            assertEquals("a\n", http(api, "", "set", "list", "tags"));
            assertEquals("true\n", http(api, "", "set", "remove", "tags", "a"));
            assertEquals(0, local.execute("queue poll jobs --json"));
            assertEquals("\"a b\"", screen.last());
            assertEquals(ExitCode.ABSENT.code(), local.execute("queue poll jobs --wait=0"));
            assertEquals("true\n", http(api, "", "queue", "offer", "jobs", "next"));
            assertEquals("next\n", http(api, "queue poll jobs --wait 1\n"));
            var numbers = node.<Integer>memberQueue("numbers");
            numbers.add(42);
            assertEquals(ExitCode.SERVER.code(), local.execute("queue poll numbers"));
            assertEquals(42, numbers.peek());
            var sub = node.<String>memberTopic("news", 4).subscribe("reader");
            assertEquals("0\n", http(api, "", "topic", "publish", "news", "first", "--capacity=4"));
            assertEquals(0, local.execute("topic publish news second --capacity 4"));
            assertEquals("1", screen.last());
            assertEquals("first", sub.poll());
            assertEquals("second", sub.poll());
            assertEquals(0, local.execute("id --json"));
            String first = screen.last();
            String second = http(api, "", "id", "--json").strip();
            assertTrue(first.startsWith("\"") && first.compareTo(second) < 0);
            assertTrue(local.complete(List.of("queue", ""), 1).contains("poll"));
        }
    }

    @Test
    void sharedCommandsHaveTheSameResultsInBothModes() throws IOException {
        int port = TestPorts.one();
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("parity-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(port)
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            Captured screen = new Captured();
            ConsoleShell local = screen.compute(node);
            assertEquals("", http(api, "", "put", "cities", "FR", "Paris"));
            assertEquals(0, local.execute("use cities"));
            assertEquals(0, local.execute("get FR"));
            assertEquals(List.of("Paris"), screen.lines());
            assertEquals(0, local.execute("put UK \"New  Town\""));
            assertEquals("New  Town\n", http(api, "", "get", "cities", "UK"));
            assertEquals("Paris\nNew  Town\n", http(api, "use cities\nget FR\nget UK\n", "shell"));
            assertEquals(
                    0,
                    local.execute(
                            List.of("put", "other", "FR", "-"),
                            new ByteArrayInputStream("Lyon\n".getBytes(StandardCharsets.UTF_8))));
            assertEquals("Lyon\nParis\n", http(api, "use cities\nget other FR\nget FR\n"));
            assertTrue(local.complete(List.of("use", ""), 1).containsAll(List.of("cities", "other")));
            assertTrue(node.applications().deploy("parity", Map.of("app.Data", new byte[] {1})));
            for (String line : List.of("apps", "apps --json", "help get")) {
                screen.clear();
                assertEquals(0, local.execute(line));
                String expected = String.join("\n", screen.lines()) + "\n";
                assertEquals(expected, http(api, "", line.split(" ")));
                assertEquals(expected, http(api, line + "\n"));
            }
            assertEquals(0, local.execute("undeploy parity"));
            assertEquals("{\"applications\":[]}\n", http(api, "", "apps", "--json"));
            assertEquals(0, local.execute("del UK"));
            assertEquals(ExitCode.ABSENT.code(), local.execute("get UK"));
            assertEquals(ExitCode.ABSENT.code(), local.execute("del UK"));
        }
    }

    @Test
    void mapCommandsUseTheSameLiveNodeInAllModes() throws Exception {
        int port = TestPorts.one();
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("maps-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(port)
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            var screen = new Captured();
            var local = screen.compute(node);
            assertEquals(0, local.execute("use cities"));
            var metrics = node.<String, Object>memberMap("metrics");
            var replicatedMetrics = node.<String, Object>memberReplicatedMap("metrics");
            metrics.put("sample", 42);
            replicatedMetrics.put("sample", 42);
            for (var command : List.of(
                    "put metrics sample changed",
                    "put metrics sample changed --ttl 60",
                    "del metrics sample",
                    "replace metrics sample changed",
                    "put metrics sample changed --replicated",
                    "del metrics sample --replicated")) {
                assertEquals(ExitCode.SERVER.code(), local.execute(command), command);
                assertEquals(ExitCode.SERVER, httpExit(api, command.split(" ")), command);
                assertEquals(42, metrics.get("sample"), command);
                assertEquals(42, replicatedMetrics.get("sample"), command);
            }
            assertEquals(0, local.execute("putIfAbsent metrics sample changed"));
            assertEquals("false", screen.last());
            assertEquals("false\n", http(api, "", "putIfAbsent", "metrics", "sample", "changed"));
            assertEquals(42, metrics.get("sample"));
            assertEquals(0, local.execute("put FR Paris --consistency ONE --ttl=0"));
            assertEquals("true\n", http(api, "use cities\nputIfAbsent UK London\n"));
            assertEquals(0, local.execute("putIfAbsent UK X"));
            assertEquals("false", screen.last());
            assertEquals(0, local.execute("replace UK York"));
            assertEquals("true", screen.last());
            assertEquals("York\n", http(api, "", "get", "cities", "UK"));
            assertEquals("FR\n(next: --offset 1)\n", http(api, "", "keys", "cities", "--limit", "1"));
            assertEquals("UK = York\n", http(api, "use cities\nlist --offset 1\n"));
            assertEquals("FR\n", http(api, "", "keys", "cities", "fr"));
            screen.clear();
            String beyond = "{\"matched\":1,\"offset\":99,\"limit\":5,\"keys\":[]}";
            assertEquals(0, local.execute("keys cities fr --offset 99 --limit 5 --json"));
            assertEquals(beyond, screen.last());
            assertEquals(
                    beyond + "\n", http(api, "", "keys", "cities", "fr", "--offset", "99", "--limit", "5", "--json"));
            assertEquals("true\n", http(api, "", "put", "cities", "FR", "Lyon", "--replicated", "--json"));
            assertEquals(0, local.execute("put DE Berlin --replicated"));
            assertEquals("Paris\n", http(api, "", "get", "cities", "FR"));
            assertEquals("Lyon\n", http(api, "", "get", "cities", "FR", "--replicated"));
            for (String line : List.of(
                    "maps",
                    "maps --json",
                    "stats cities",
                    "stats cities --json",
                    "size cities",
                    "contains cities UK --consistency ONE",
                    "keys cities --json",
                    "list cities --limit=1 --offset=1 --json",
                    "list cities --replicated",
                    "get cities FR --json --replicated",
                    "contains cities DE --replicated",
                    "size cities --replicated",
                    "keys cities --replicated --json")) {
                screen.clear();
                assertEquals(0, local.execute(line), line);
                String expected = String.join("\n", screen.lines()) + "\n";
                assertEquals(expected, http(api, "", line.split(" ")), line);
                assertEquals(expected, http(api, line + "\n"), line);
            }
            assertEquals(0, local.execute("del DE --replicated"));
            assertEquals("true\n", http(api, "", "clear", "cities", "--replicated", "--json"));
            assertEquals(0, node.memberReplicatedMap("cities").size());
            assertEquals(2, node.memberMap("cities").size());
            assertEquals(0, local.execute("clear"));
            assertEquals("0\n", http(api, "", "size", "cities"));
            assertEquals(0, local.execute("put tmp local --ttl=1"));
            assertEquals("", http(api, "", "put", "cities", "remote", "short", "--ttl", "1"));
            assertEquals(2, node.memberMap("cities").size());
            Thread.sleep(1100);
            assertEquals("false\nfalse\n", http(api, "use cities\ncontains tmp\ncontains remote\n"));
        }
    }

    /** The exit status of a remote command, which must print nothing. */
    static ExitCode httpExit(HttpApi api, String... args) {
        var stdout = new ByteArrayOutputStream();
        Cli cli = new Cli(
                Map.of("LEGIO_SERVER", "http://127.0.0.1:" + api.port()),
                new ByteArrayInputStream(new byte[0]),
                new PrintStream(stdout, true, StandardCharsets.UTF_8),
                new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8));
        ExitCode code = cli.run(args);
        assertEquals("", stdout.toString(StandardCharsets.UTF_8));
        return code;
    }

    static String http(HttpApi api, String input, String... args) {
        var stdout = new ByteArrayOutputStream();
        var stderr = new ByteArrayOutputStream();
        Cli cli = new Cli(
                Map.of("LEGIO_SERVER", "http://127.0.0.1:" + api.port()),
                new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)),
                new PrintStream(stdout, true, StandardCharsets.UTF_8),
                new PrintStream(stderr, true, StandardCharsets.UTF_8));
        assertEquals(ExitCode.OK, cli.run(args), stderr::toString);
        assertEquals("", stderr.toString(StandardCharsets.UTF_8));
        return stdout.toString(StandardCharsets.UTF_8);
    }

    @Test
    void decimalPredicatesKeepTheirPrecisionWithAndWithoutAnIndex() throws Exception {
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("decimals-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(TestPorts.one())
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            var ids = node.<String, Long>memberMap("ids");
            ids.put("lower", 9007199254740992L);
            ids.put("upper", 9007199254740993L);
            node.<String, BigDecimal>memberMap("prices").put("tea", new BigDecimal("1.10"));
            var screen = new Captured();
            var local = screen.compute(node);
            for (String index : List.of("none", "hash", "sorted")) {
                if (!index.equals("none")) {
                    for (String map : List.of("ids", "prices")) {
                        http(api, "", "index", "add", map, "this", index);
                    }
                }
                assertEquals(
                        "__key=upper\n",
                        http(api, "", "query", "ids", "this=9007199254740993.0", "--select", "__key"),
                        index);
                assertEquals("1\n", http(api, "", "query", "prices", "this=1.10", "--aggregate", "count"), index);
                assertEquals(0, local.execute("query prices this=1.1 --aggregate count"));
                assertEquals("1", screen.last(), index);
                if (!index.equals("none")) {
                    for (String map : List.of("ids", "prices")) {
                        http(api, "", "index", "drop", map, "this");
                    }
                }
            }
        }
    }

    /** An order with a {@code double} amount, as an application writes it. */
    public record Order(String customer, double amount) {}

    @Test
    void decimalLiteralsMatchDoublesAsJavaComparesThem() throws Exception {
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("doubles-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(TestPorts.one())
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            var doubles = node.<String, Double>memberMap("doubles");
            doubles.put("a", 0.1);
            doubles.put("b", 19.99);
            doubles.put("c", 0.3);
            var orders = node.<String, Order>memberMap("orders");
            orders.put("o1", new Order("Ann", 0.1));
            orders.put("o2", new Order("Bob", 19.99));
            orders.put("o3", new Order("Cid", 0.3));
            orders.put("o4", new Order("Dan", 12.5));
            Map<String, String> expected = new LinkedHashMap<>();
            expected.put("doubles this=0.1", "a");
            expected.put("doubles this=19.99", "b");
            expected.put("doubles this<=0.1", "a");
            expected.put("doubles this=0.30", "c");
            expected.put("doubles this<0.3", "a");
            expected.put("orders amount=0.1", "o1");
            expected.put("orders amount=19.99", "o2");
            expected.put("orders amount<=0.1", "o1");
            expected.put("orders amount=0.30", "o3");
            expected.put("orders amount<0.3", "o1");
            expected.put("orders amount>=12.50", "o2,o4");
            var screen = new Captured();
            var local = screen.compute(node);
            for (String index : List.of("none", "hash", "sorted")) {
                if (!index.equals("none")) {
                    http(api, "", "index", "add", "doubles", "this", index);
                    http(api, "", "index", "add", "orders", "amount", index);
                }
                for (var e : expected.entrySet()) {
                    String[] query = e.getKey().split(" ");
                    String what = index + " " + e.getKey();
                    assertEquals(
                            e.getValue(), keys(http(api, "", "query", query[0], query[1], "--select", "__key")), what);
                    screen.clear();
                    assertEquals(0, local.execute("query " + e.getKey() + " --select __key"), what);
                    assertEquals(e.getValue(), keys(String.join("\n", screen.lines())), what);
                }
                if (!index.equals("none")) {
                    http(api, "", "index", "drop", "doubles", "this");
                    http(api, "", "index", "drop", "orders", "amount");
                }
            }
        }
    }

    /** The keys of {@code --select __key} lines, sorted and joined by commas. */
    private static String keys(String lines) {
        return String.join(
                ",",
                lines.lines()
                        .filter(l -> !l.isBlank())
                        .map(l -> l.replace("__key=", "").strip())
                        .sorted()
                        .toList());
    }

    @Test
    void queryAndIndex() throws Exception {
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("parity-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(TestPorts.one())
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            var screen = new Captured();
            var local = screen.compute(node);

            var orders = node.<String, Map<String, Object>>memberMap("orders");
            orders.put("a", Map.of("cost", 8, "town", Map.of("id", "Paris")));
            orders.put("b", Map.of("cost", 2, "town", Map.of("id", "Lyon")));
            assertEquals("cost SORTED\n", http(api, "", "index", "add", "orders", "cost", "sorted"));
            assertEquals(0, local.execute("index list orders"));
            assertEquals("cost SORTED", screen.last());
            assertEquals(
                    "[{\"__key\":\"a\",\"cost\":8}]\n",
                    http(
                            api,
                            "",
                            "query",
                            "orders",
                            "cost>3 and town.id='Paris' or cost=20",
                            "--select",
                            "__key,cost",
                            "--json"));
            assertEquals(0, local.execute("query orders * --group-by town.id --aggregate sum:cost --json"));
            assertEquals(
                    screen.last() + "\n", http(api, "query orders * --group-by town.id --aggregate sum:cost --json\n"));
            assertTrue(screen.last().contains("8.0"));
            assertEquals("5.0\n", http(api, "", "query", "orders", "*", "--aggregate", "avg:cost"));
            assertEquals(0, local.execute("index drop orders cost"));
            assertEquals("[]\n", http(api, "", "index", "list", "orders", "--json"));
            node.changeIndex("orders", "town.id", io.fginc.legio.MapConfig.IndexType.HASH);
            assertEquals("java:town.id HASH\n", http(api, "", "index", "list", "orders"));
            assertEquals(0, local.execute("index drop orders java:town.id"));
            assertTrue(node.indexes("orders").isEmpty());
            assertTrue(local.execute("query orders town.id.getClass.name=abc") != 0);
        }
    }

    @Test
    void filesStreamThroughBothBackends() throws Exception {
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("parity-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(TestPorts.one())
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            var screen = new Captured();
            var local = screen.compute(node);

            var dir = java.nio.file.Files.createTempDirectory("parity");
            var source = dir.resolve("in.bin");
            var dest = dir.resolve("out.bin");
            try {
                byte[] data = new byte[3000000];
                new java.util.Random(1).nextBytes(data);
                java.nio.file.Files.write(source, data);
                assertEquals(
                        "{\"bytes\":3000000}\n",
                        http(api, "", "upload", source.toString(), "docs/item", "--tree", "archive", "--json"));
                assertEquals(0, local.execute("use files archive"));
                assertEquals(0, local.execute("mv docs/item docs/second"));
                assertTrue(http(api, "use files archive\nstat docs/second --json\n")
                        .contains("3000000"));
                http(api, "", "download", "docs/second", dest.toString(), "--tree", "archive");
                assertEquals(-1L, java.nio.file.Files.mismatch(source, dest));
                assertTrue(local.execute("download missing " + dest) != 0);
                assertEquals(-1L, java.nio.file.Files.mismatch(source, dest));
                assertTrue(http(api, "", "trees").contains("archive"));
                http(api, "", "rm", "docs/second", "--tree", "archive");
            } finally {
                java.nio.file.Files.deleteIfExists(source);
                java.nio.file.Files.deleteIfExists(dest);
                java.nio.file.Files.delete(dir);
            }
        }
    }

    @Test
    void administration() throws Exception {
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("parity-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(TestPorts.one())
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            var screen = new Captured();
            var local = screen.compute(node);

            assertEquals("west\n", http(api, "", "attribute", "set", "zone", "west"));
            assertEquals("null\n", http(api, "", "attribute", "get", "missing", "--json"));
            assertEquals(0, local.execute("attribute get zone"));
            assertEquals("west", screen.last());
            assertTrue(http(api, "members --json\n").contains("\"zone\":\"west\""));
            for (String op : List.of("members", "partitions", "migrations", "quorum", "state")) {
                // The member still publishes attributes after its start: the state may change between the two reads.
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                String remote;
                do {
                    assertEquals(0, local.execute(op + " --json"));
                    remote = http(api, "", op, "--json");
                } while (!remote.equals(screen.last() + "\n") && System.nanoTime() < deadline);
                assertEquals(screen.last() + "\n", remote);
            }
            String metrics = http(api, "", "metrics", "--json");
            assertTrue(metrics.contains("primaryPartitions"));
            assertTrue(metrics.contains("\"offHeap\":null"));
            assertEquals("FROZEN\n", http(api, "", "state", "FROZEN"));
            assertEquals(0, local.execute("state ACTIVE"));
            assertEquals("ACTIVE", screen.last());
        }
    }

    @Test
    void metricsIncludeOffHeapStorageWithAndWithoutALimit() throws Exception {
        for (long limit : List.of(1L << 20, Long.MAX_VALUE)) {
            var config = LegioConfig.builder()
                    .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                    .clusterName("metrics-" + UUID.randomUUID())
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .port(TestPorts.one())
                    .multicast(false)
                    .persistIdentity(false)
                    .banner(false)
                    .offHeapMaps("orders");
            if (limit != Long.MAX_VALUE) config.offHeapMaxBytes(limit);
            try (var node = LegioNode.start(config.build());
                    var api = HttpApi.local(node)) {
                node.<String, String>memberMap("orders").put("a", "initial");
                var memory =
                        node.info().members().getFirst().storage().orElseThrow().offHeap();
                assertTrue(memory.usedBytes() > 0);
                String expected = "\"offHeap\":{\"usedBytes\":" + memory.usedBytes()
                        + ",\"reservedBytes\":" + memory.reservedBytes()
                        + ",\"maxBytes\":" + (limit == Long.MAX_VALUE ? "null" : limit) + "}";
                assertTrue(http(api, "", "info", "--json").contains(expected));
                assertTrue(http(api, "", "metrics", "--json").contains(expected));
                var screen = new Captured();
                assertEquals(0, screen.compute(node).execute("metrics --json"));
                assertTrue(screen.last().contains(expected));
            }
        }
    }

    @Test
    void jobCommands() throws Exception {
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("parity-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(TestPorts.one())
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            var screen = new Captured();
            var local = screen.compute(node);

            var file = java.nio.file.Files.createTempFile("app", ".jar");
            try {
                try (var jar = new java.util.jar.JarOutputStream(java.nio.file.Files.newOutputStream(file));
                        var bytes = ExampleTask.class.getResourceAsStream("ExampleTask.class")) {
                    jar.putNextEntry(new java.util.jar.JarEntry("io/fginc/legio/console/ExampleTask.class"));
                    bytes.transferTo(jar);
                    jar.closeEntry();
                }
                String task = "tools io.fginc.legio.console.ExampleTask";
                assertEquals(
                        0,
                        local.execute("apps deploy " + file + " tools"),
                        () -> screen.lines().toString());
                assertTrue(http(api, "", "apps", "list").contains("tools"));
                for (String target : List.of(
                        "all", "key cities FR", "member " + node.localMember().uuid())) {
                    assertEquals(
                            0,
                            local.execute("task " + task + " " + target),
                            () -> screen.lines().toString());
                    assertTrue(screen.last().contains("ran"));
                }
                assertEquals(0, local.execute("cron add tick \"0 12 * * *\" " + task));
                assertTrue(http(api, "", "cron", "list", "--json").contains("tick"));
                assertEquals(0, local.execute("job submit single " + task));
                String status = http(api, "", "job", "status", "single", "--json");
                assertTrue(status.contains("state"));
                assertTrue(status.contains("\"steps\":1"), status);
                assertTrue(http(api, "jobs\n").contains("single"));
                assertEquals(0, local.execute("job remove tick"));
                assertEquals(0, local.execute("job cancel single"));
                assertEquals(0, local.execute("apps remove tools"));
            } finally {
                java.nio.file.Files.deleteIfExists(file);
            }
        }
    }

    private static final CountDownLatch RELEASE_TASK = new CountDownLatch(1);

    @Test
    void publicationStateAgreesInEmbeddedAndHttpConsoles() throws Exception {
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("outcome-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(TestPorts.one())
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            var screen = new Captured();
            var local = screen.compute(node);
            var view = Datasets.on(node).publishing(new DatasetJob.Access(Duration.ofMinutes(1), Set.of(), Set.of()));
            var success = view.range(0, 10, 2).countTracked();
            assertEquals(10L, success.result().get(10, TimeUnit.SECONDS));
            assertEquals(0, local.execute("dataset outcome " + success.id()));
            assertEquals(success.id() + " SUCCEEDED", screen.last());
            assertEquals(screen.last() + "\n", http(api, "", "dataset", "outcome", success.id()));
            try {
                var job = view.range(0, 1, 1).foreachTracked(n -> {
                    try {
                        RELEASE_TASK.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException stopped) {
                        Thread.currentThread().interrupt();
                    }
                });
                assertTrue(Datasets.on(node).cancelJob(job.id()));
                assertEquals(0, local.execute("dataset outcome " + job.id() + " --json"));
                assertEquals("{\"id\":\"" + job.id() + "\",\"status\":\"CANCELLED\"}", screen.last());
                assertEquals(screen.last() + "\n", http(api, "dataset outcome " + job.id() + " --json\n"));
            } finally {
                RELEASE_TASK.countDown();
            }
            assertTrue(local.execute("dataset outcome unknown") != 0);
        }
    }

    @Test
    void datasetStages() throws Exception {
        try (var node = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName("parity-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1")
                        .publicAddress("127.0.0.1")
                        .port(TestPorts.one())
                        .multicast(false)
                        .persistIdentity(false)
                        .banner(false)
                        .build());
                var api = HttpApi.local(node)) {
            var screen = new Captured();
            var local = screen.compute(node);

            node.<String, String>memberMap("cities").putAll(Map.of("a", "Rome", "b", "Rome", "c", "Paris"));
            String result = http(api, "", "dataset", "run", "cities", "distinct");
            assertTrue(result.endsWith(" count=2\n"), result);
            String id = result.split(" ")[0];
            assertEquals(0, local.execute("dataset status " + id + " --json"));
            assertTrue(screen.last().contains("\"stages\""));
            assertTrue(screen.last().contains("SUCCEEDED"));
            assertTrue(screen.last().contains("\"parents\":[0]"), screen.last());
            assertTrue(screen.last().contains("\"slowest\":[{\"unit\":"), screen.last());
            assertTrue(screen.last().contains("\"durationMicros\":"), screen.last());
            assertTrue(screen.last().contains("\"shuffleBytes\":"), screen.last());
            assertTrue(screen.last().contains("\"retries\":0"), screen.last());
            assertEquals(screen.last() + "\n", http(api, "dataset watch " + id + " --json\n"));
            String detail = http(api, "", "dataset", "status", id);
            assertTrue(detail.contains("[0] → stage 1"), detail);
            assertTrue(detail.contains("retries=0 slowest=[p"), detail);
            assertEquals(0, local.execute("dataset run cities"));
            assertTrue(screen.last().endsWith(" count=3"));
            assertTrue(http(api, "", "dataset", "jobs").contains("stage 0"));
            assertTrue(local.execute("dataset status unknown") != 0);
        }
    }
}
