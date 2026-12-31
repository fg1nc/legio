package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlType;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.apache.calcite.avatica.Meta.StatementType;
import org.apache.calcite.avatica.remote.Service;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(120)
class JdbcFailureTest {
    private static JdbcServer serve(LegioNode node) throws Exception {
        return JdbcServer.on(node)
                .bind(new InetSocketAddress("127.0.0.1", 0))
                .localTables()
                .writableTables("", "clients", "reserved_name")
                .start();
    }

    private static String url(int port) {
        return "jdbc:legio://127.0.0.1:" + port;
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("Cluster did not converge");
            Thread.sleep(50);
        }
    }

    private record Outcome(int count, String state) {}

    private static Outcome attempt(CyclicBarrier start, PreparedStatement statement) throws Exception {
        start.await(10, TimeUnit.SECONDS);
        try {
            return new Outcome(statement.executeUpdate(), null);
        } catch (SQLException failure) {
            return new Outcome(-1, failure.getSQLState());
        }
    }

    // Both statements were planned against the same catalogue before either reached execution.
    private static int race(PreparedStatement a, PreparedStatement b, int expected, Set<String> rejected)
            throws Exception {
        var barrier = new CyclicBarrier(2);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(() -> attempt(barrier, a));
            var second = pool.submit(() -> attempt(barrier, b));
            var replies = List.of(first.get(30, TimeUnit.SECONDS), second.get(30, TimeUnit.SECONDS));
            int winner = replies.indexOf(new Outcome(expected, null));
            assertTrue(winner >= 0, replies::toString);
            var loser = replies.get(1 - winner);
            assertEquals(-1, loser.count(), replies::toString);
            assertTrue(loser.state() != null && rejected.contains(loser.state()), replies::toString);
            return winner;
        }
    }

    @Test
    void incompatibleCreatesAndDuplicateKeysHaveOneWinnerAcrossGateways() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = "race-" + UUID.randomUUID();
        try (var a = JdbcDemo.member(cluster, ports[0]);
                var b = JdbcDemo.member(cluster, ports[1], "127.0.0.1:" + ports[0])) {
            await(() -> a.isReady()
                    && b.isReady()
                    && a.members().size() == 2
                    && b.members().size() == 2);
            try (var first = serve(a);
                    var second = serve(b);
                    var left = DriverManager.getConnection(url(first.address().getPort()));
                    var right = DriverManager.getConnection(url(second.address().getPort()))) {
                try (var createA =
                                left.prepareStatement("CREATE TABLE clients (id INTEGER PRIMARY KEY, label VARCHAR)");
                        var createB =
                                right.prepareStatement("CREATE TABLE clients (id BIGINT PRIMARY KEY, label VARCHAR)")) {
                    int winner = race(createA, createB, 0, Set.of("42S01", "40001"));
                    var table = SqlMaps.of(a).managed("clients").orElseThrow();
                    assertEquals(table, SqlMaps.of(b).managed("clients").orElseThrow());
                    assertEquals(
                            winner == 0 ? SqlType.INTEGER : SqlType.BIGINT,
                            table.schema().columns().getFirst().type());
                }
                String insert = "INSERT INTO clients VALUES(7,?)";
                try (var writeA = left.prepareStatement(insert);
                        var writeB = right.prepareStatement(insert)) {
                    writeA.setString(1, "A");
                    writeB.setString(1, "B");
                    int winner = race(writeA, writeB, 1, Set.of("23505"));
                    for (var client : List.of(left, right)) {
                        try (var statement = client.createStatement();
                                var rows = statement.executeQuery("SELECT label FROM clients WHERE id=7")) {
                            assertTrue(rows.next());
                            assertEquals(winner == 0 ? "A" : "B", rows.getString(1));
                            assertFalse(rows.next());
                        }
                    }
                }
            }
        }
    }

    @Test
    void lostReplyDoesNotReplayAndAnotherGatewayRecoversAfterMemberLoss(@TempDir Path dir) throws Exception {
        var ports = TestPorts.free(2);
        String cluster = "lost-reply-" + UUID.randomUUID();
        Path log = dir.resolve("child.log");
        Path ready = dir.resolve("ready");
        try (var survivor = JdbcDemo.member(cluster, ports[0]);
                var gateway = serve(survivor);
                var reader = DriverManager.getConnection(url(gateway.address().getPort()));
                var statement = reader.createStatement()) {
            statement.executeUpdate("CREATE TABLE clients (id INTEGER PRIMARY KEY, label VARCHAR)");
            var child = new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java")
                                    .toString(),
                            "-XX:TieredStopAtLevel=1",
                            "-cp",
                            System.getProperty("legio.jdbc.test.classpath", System.getProperty("java.class.path")),
                            JdbcFailureTest.class.getName(),
                            cluster,
                            Integer.toString(ports[1]),
                            "127.0.0.1:" + ports[0],
                            ready.toString())
                    .redirectErrorStream(true)
                    .redirectOutput(log.toFile())
                    .start();
            try {
                await(() -> !child.isAlive()
                        || (Files.exists(ready)
                                && survivor.isReady()
                                && survivor.members().size() == 2));
                assertTrue(child.isAlive(), Files.readString(log));
                String create = "CREATE TABLE reserved_name (id INTEGER PRIMARY KEY)";
                assertEquals(
                        "40001",
                        assertThrows(SQLException.class, () -> statement.executeUpdate(create))
                                .getSQLState());
                var data = survivor.<Integer, Row>memberMap("clients");
                String local = survivor.localMember().uuid();
                int key = IntStream.range(1, 1000)
                        .filter(id ->
                                !local.equals(data.ownerOf(id).orElseThrow().uuid()))
                        .findFirst()
                        .orElseThrow();
                loseReply(Integer.parseInt(Files.readString(ready)), key);
                assertEquals("confirmed", data.get(key).get("label"));
                assertNotEquals(local, data.ownerOf(key).orElseThrow().uuid());
                assertTrue(child.destroyForcibly().waitFor(10, TimeUnit.SECONDS));
                await(() -> survivor.isReady() && survivor.memberGenerations().size() == 1);
                // The departed process never closed its exclusive permit.
                assertEquals(0, statement.executeUpdate(create));
                assertEquals(local, data.ownerOf(key).orElseThrow().uuid());
                try (var rows = statement.executeQuery("SELECT label FROM clients WHERE id=" + key)) {
                    assertTrue(rows.next());
                    assertEquals("confirmed", rows.getString(1));
                    assertFalse(rows.next());
                }
                assertEquals(1, statement.executeUpdate("UPDATE clients SET label='recovered' WHERE id=" + key));
                assertEquals("recovered", data.get(key).get("label"));
            } finally {
                if (child.isAlive()) child.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
            }
        }
    }

    // Forward all calls to a real member, then close the first successful execution without headers.
    // Count requests at the wire: a silently retried INSERT would otherwise leave the same single row.
    private static void loseReply(int port, int key) throws Exception {
        var attempts = new AtomicInteger();
        var dropped = new AtomicInteger();
        var relay = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        try (var http = HttpClient.newHttpClient()) {
            var codec = new ReadProtobuf();
            relay.createContext("/avatica", exchange -> {
                try (exchange) {
                    byte[] body = exchange.getRequestBody().readAllBytes();
                    boolean execute = codec.parseRequest(body) instanceof Service.ExecuteRequest;
                    if (execute) attempts.incrementAndGet();
                    var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/avatica"))
                            .timeout(Duration.ofSeconds(25))
                            .header("Content-Type", "application/octet-stream")
                            .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                            .build();
                    var response = http.send(request, HttpResponse.BodyHandlers.ofByteArray());
                    if (execute && response.statusCode() == 200 && dropped.compareAndSet(0, 1)) return;
                    exchange.sendResponseHeaders(response.statusCode(), response.body().length);
                    exchange.getResponseBody().write(response.body());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            relay.start();
            try (var connection =
                            DriverManager.getConnection(url(relay.getAddress().getPort()));
                    var insert = connection.prepareStatement("INSERT INTO clients VALUES(?,?)")) {
                insert.setInt(1, key);
                insert.setString(2, "confirmed");
                var lost = assertThrows(SQLException.class, insert::executeUpdate);
                assertEquals("40003", lost.getSQLState());
                Throwable cause = lost;
                while (cause.getCause() != null) cause = cause.getCause();
                assertInstanceOf(java.io.IOException.class, cause);
            }
            assertEquals(1, dropped.get());
            assertEquals(1, attempts.get());
        } finally {
            relay.stop(0);
        }
    }

    @SuppressWarnings("try")
    public static void main(String[] args) throws Exception {
        try (var child = JdbcDemo.member(args[0], Integer.parseInt(args[1]), args[2])) {
            await(() -> child.isReady() && child.members().size() == 2);
            try (var gateway = serve(child);
                    var held = TableAccess.enter(child, "reserved_name", StatementType.ALTER)) {
                var ready = Path.of(args[3]);
                var tmp = Files.writeString(
                        ready.resolveSibling("starting"),
                        Integer.toString(gateway.address().getPort()));
                Files.move(tmp, ready);
                new CountDownLatch(1).await(90, TimeUnit.SECONDS);
            }
        }
    }
}
