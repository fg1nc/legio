package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.jdbc.server.JdbcServer;
import io.fginc.legio.server.spi.Access;
import io.fginc.legio.server.spi.AdminAction;
import io.fginc.legio.server.spi.AuditSink;
import io.fginc.legio.server.spi.ServerExtension;
import io.fginc.legio.server.spi.SignIn;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiPredicate;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

/** JDBC obeys the sign-in and the audit of the extensions, seen from the real Legio driver. */
@Timeout(120)
class JdbcExtensionsTest {
    private static final String PASSWORD = "jdbc-test-password";
    private static LegioNode legio;
    private static HttpClient http;

    private final Directory directory = new Directory();
    private Extensions extensions;
    private HttpApi api;
    private JdbcServer jdbc;

    @BeforeAll
    static void start() {
        legio = LegioNode.start(LegioConfig.builder()
                .clusterName("jdbc-extensions-" + UUID.randomUUID())
                .multicast(false)
                .persistIdentity(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .service(Datasets.SERVICE)
                .banner(false)
                .build());
        http = HttpClient.newHttpClient();
    }

    @AfterAll
    static void stop() {
        http.close();
        legio.shutdown();
    }

    @BeforeEach
    void tables() {
        var schema = SqlSchema.of(new SqlColumn("id", SqlType.INTEGER), new SqlColumn("label", SqlType.VARCHAR));
        for (String name : List.of("prices", "salaries")) {
            var map = legio.<Integer, Row>memberMap(name);
            for (int i = 1; i <= 300; i++) map.put(i, new Row(List.of("id", "label"), List.of(i, "value " + i)));
            SqlMaps.of(legio).declare(name, schema);
        }
    }

    @AfterEach
    void close() {
        if (jdbc != null) jdbc.close();
        if (api != null) api.close();
        if (extensions != null) extensions.close();
        for (String name : List.of("orders", "Mixed")) {
            legio.memberMap(name).clear();
            legio.memberMap(SqlMaps.DECLARED).remove(name);
        }
    }

    /** A directory of people, whose rights and audit each test sets. */
    private static final class Directory implements ServerExtension.Provider, ServerExtension {
        final Map<String, Access> people = new ConcurrentHashMap<>();
        final List<String> operations = new CopyOnWriteArrayList<>();
        final List<String> administration = new CopyOnWriteArrayList<>();
        boolean signsIn = true;
        boolean audits = true;
        AuditSink sink;
        RuntimeException onStart;

        @Override
        public String name() {
            return "ldap";
        }

        @Override
        public int contract() {
            return CONTRACT;
        }

        @Override
        public ServerExtension start(Map<String, String> environment) {
            if (onStart != null) throw onStart;
            return this;
        }

        @Override
        public Optional<SignIn> signIn() {
            return signsIn
                    ? Optional.of(request -> request.header("Authorization").map(people::get))
                    : Optional.empty();
        }

        @Override
        public Optional<AuditSink> audit() {
            return Optional.of(to(administration));
        }

        @Override
        public Optional<AuditSink> operationAudit() {
            return !audits ? Optional.empty() : Optional.of(sink != null ? sink : to(operations));
        }

        private static AuditSink to(List<String> lines) {
            return new AuditSink() {
                @Override
                public void record(AdminAction action) {
                    throw new AssertionError("the server gives the targets");
                }

                @Override
                public void recordWithTargets(AdminAction action, List<String> targets) {
                    assertEquals("127.0.0.1", action.source());
                    assertEquals(legio.localMember().uuid(), action.member());
                    lines.add(action.actor() + " " + action.action() + targets + " " + action.result() + " "
                            + action.status());
                }
            };
        }

        void knows(String name, BiPredicate<String, Boolean> maps) {
            people.put(basic(name), person(name, false, maps));
        }

        List<String> taken() {
            var lines = List.copyOf(operations);
            operations.clear();
            return lines;
        }
    }

    private static String basic(String name) {
        return "Basic " + Base64.getEncoder().encodeToString((name + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));
    }

    private static Access person(String name, boolean operator, BiPredicate<String, Boolean> maps) {
        return new Access() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public boolean operator() {
                return operator;
            }

            @Override
            public boolean map(String map, boolean write) {
                return maps.test(map, write);
            }
        };
    }

    private void serve(String... settings) throws Exception {
        var env = new java.util.HashMap<>(Map.of("LEGIO_EXTENSIONS", "ldap", "LEGIO_JDBC", "true"));
        env.put("LEGIO_JDBC_PORT", "0");
        for (int i = 0; i < settings.length; i += 2) env.put(settings[i], settings[i + 1]);
        List<Supplier<ServerExtension.Provider>> installed = new ArrayList<>();
        installed.add(() -> directory);
        var own = HttpSecurity.fromEnvironment(env);
        var configured = JdbcSettings.fromEnvironment(env, own);
        extensions = Extensions.start(env, installed);
        extensions.joined(legio);
        var security = extensions.protect(own);
        api = HttpApi.start(legio, 0, false, false, security, null);
        jdbc = configured.start(legio, security, extensions, api.audit());
    }

    private Connection connect(String user) throws SQLException {
        return DriverManager.getConnection(url(), user, PASSWORD);
    }

    private String url() {
        return "jdbc:legio://127.0.0.1:" + jdbc.address().getPort();
    }

    private static String state(Executable refused) {
        return assertThrows(SQLException.class, refused).getSQLState();
    }

    private static List<String> tables(Connection c) throws SQLException {
        var names = new ArrayList<String>();
        try (var rows = c.getMetaData().getTables(null, null, "%", null)) {
            while (rows.next()) names.add(rows.getString("TABLE_NAME"));
        }
        return names;
    }

    private static int count(Connection c, String query) throws SQLException {
        try (var s = c.createStatement();
                var rows = s.executeQuery(query)) {
            int n = 0;
            while (rows.next()) n++;
            return n;
        }
    }

    /** The same rule as over HTTP: an unknown caller is answered first, then recorded. */
    private void awaitOperations(int size) throws InterruptedException {
        for (int i = 0; i < 500 && directory.operations.size() < size; i++) Thread.sleep(10);
        assertEquals(size, directory.operations.size(), directory.operations::toString);
    }

    @Test
    void theRightsOnMapsOpenTheTables() throws Exception {
        directory.knows("alice", (map, write) -> map.equals("prices") && !write);
        serve();
        try (var c = connect("alice");
                var s = c.createStatement()) {
            assertEquals(List.of("prices"), tables(c));
            assertEquals(300, count(c, "SELECT * FROM prices"));
            assertEquals("42000", state(() -> s.executeQuery("SELECT * FROM salaries")));
            assertEquals("42501", state(() -> s.executeUpdate("INSERT INTO prices VALUES (1, 'x')")));
            assertEquals("42501", state(() -> s.executeUpdate("CREATE TABLE orders (id BIGINT PRIMARY KEY)")));
            assertEquals("42501", state(() -> s.executeUpdate("DROP TABLE salaries")));
        }
        assertEquals("28000", state(() -> connect("bob").close()));
        assertEquals("28000", state(() -> DriverManager.getConnection(url()).close()));
        awaitOperations(9);
        assertEquals(
                List.of(
                        "ldap:alice data.sql.connect[] accepted 200",
                        "ldap:alice data.sql.metadata[] accepted 200",
                        "ldap:alice data.sql.read[prices] accepted 200",
                        "ldap:alice data.sql.read[salaries] refused 500",
                        "ldap:alice data.sql.write[prices] refused 500",
                        "ldap:alice data.sql.ddl[] refused 500",
                        "ldap:alice data.sql.ddl[salaries] refused 500",
                        "unauthenticated data.sql.connect[] refused 401",
                        "unauthenticated data.sql.connect[] refused 401"),
                directory.taken());
    }

    @Test
    void schemaChangesAlsoJoinTheAdministrationHistory() throws Exception {
        directory.knows("editor", (map, write) -> Set.of("orders", "Mixed").contains(map));
        directory.people.put(basic("root"), person("root", true, (map, write) -> false));
        serve();
        try (var c = connect("editor");
                var s = c.createStatement()) {
            assertFalse(c.isReadOnly());
            s.executeUpdate("CREATE TABLE orders (id BIGINT PRIMARY KEY, city VARCHAR(5))");
            s.executeUpdate("ALTER TABLE orders ADD COLUMN zip VARCHAR(5)");
            assertEquals(1, s.executeUpdate("INSERT INTO orders VALUES (1, 'Lyon', null)"));
            assertEquals("23505", state(() -> s.executeUpdate("INSERT INTO orders VALUES (1, 'Lyon', null)")));
            assertEquals("42501", state(() -> s.executeUpdate("TRUNCATE TABLE orders")));
            assertEquals("42501", state(() -> s.executeUpdate("DROP TABLE orders")));
        }
        try (var c = connect("root");
                var s = c.createStatement()) {
            s.executeUpdate("TRUNCATE TABLE orders");
            s.executeUpdate("DROP TABLE orders");
        }
        assertEquals(
                List.of(
                        "ldap:editor data.sql.connect[] accepted 200",
                        "ldap:editor data.sql.ddl[orders] accepted 200",
                        "ldap:editor data.sql.ddl[orders] accepted 200",
                        "ldap:editor data.sql.write[orders] accepted 200",
                        "ldap:editor data.sql.write[orders] refused 500",
                        "ldap:editor data.sql.ddl[orders] refused 500",
                        "ldap:editor data.sql.ddl[orders] refused 500",
                        "ldap:root data.sql.connect[] accepted 200",
                        "ldap:root data.sql.ddl[orders] accepted 200",
                        "ldap:root data.sql.ddl[orders] accepted 200"),
                directory.taken());
        assertEquals(
                List.of(
                        "ldap:editor table.create[orders] accepted 200",
                        "ldap:editor table.alter[orders] accepted 200",
                        "ldap:editor table.drop[orders] refused 500",
                        "ldap:root table.drop[orders] accepted 200"),
                directory.administration);
        var history = http.send(
                        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + "/cluster/audit"))
                                .header("Authorization", basic("root"))
                                .build(),
                        HttpResponse.BodyHandlers.ofString())
                .body();
        assertTrue(
                history.contains("\"action\":\"table.create\",\"result\":\"accepted\",\"status\":200,"
                        + "\"target\":\"orders\""),
                history);
        assertEquals(5, history.split("\"action\":", -1).length, history);
    }

    @Test
    void oneStatementIsOneOperationWhateverItsPagesAndRows() throws Exception {
        directory.knows("alice", (map, write) -> true);
        serve();
        try (var c = connect("alice")) {
            try (var s = c.createStatement()) {
                s.setFetchSize(7);
                try (var rows = s.executeQuery("SELECT * FROM prices")) {
                    int n = 0;
                    while (rows.next()) n++;
                    assertEquals(300, n);
                }
                s.executeUpdate("CREATE TABLE orders (id BIGINT PRIMARY KEY, city VARCHAR(5))");
            }
            try (var s = c.createStatement();
                    var rows = s.executeQuery("SELECT 1")) {
                assertTrue(rows.next(), "the test of a connection pool");
            }
            try (var p = c.prepareStatement("UPSERT INTO orders VALUES (?, ?)")) {
                for (long id = 1; id <= 100; id++) {
                    p.setLong(1, id);
                    p.setString(2, "Lyon");
                    p.addBatch();
                }
                assertEquals(100, p.executeBatch().length);
            }
            try (var s = c.createStatement()) {
                s.addBatch("DELETE FROM orders WHERE id = 1");
                s.addBatch("INSERT INTO orders VALUES (2, 'taken')");
                var partial = assertThrows(BatchUpdateException.class, s::executeBatch);
                assertArrayEquals(new int[] {1}, partial.getUpdateCounts());
            }
            try (var s = c.createStatement()) {
                s.addBatch("DELETE FROM orders WHERE id = 3");
                s.addBatch("DROP TABLE orders");
                assertThrows(BatchUpdateException.class, s::executeBatch);
            }
            try (var p = c.prepareStatement("SELECT city FROM orders WHERE id = ?")) {
                for (long id = 2; id <= 3; id++) {
                    p.setLong(1, id);
                    try (var rows = p.executeQuery()) {
                        assertTrue(rows.next());
                    }
                }
            }
        }
        assertEquals(
                List.of(
                        "ldap:alice data.sql.connect[] accepted 200",
                        "ldap:alice data.sql.read[prices] accepted 200",
                        "ldap:alice data.sql.ddl[orders] accepted 200",
                        "ldap:alice data.sql.write[orders] accepted 200",
                        // The first change stays: this batch is not simply refused.
                        "ldap:alice data.sql.write[orders] error 500",
                        "ldap:alice data.sql.write[orders] refused 500",
                        "ldap:alice data.sql.read[orders] accepted 200",
                        "ldap:alice data.sql.read[orders] accepted 200"),
                directory.taken());
    }

    @Test
    void theAuditNeverHoldsTheStatementNorItsValues() throws Exception {
        directory.knows("alice", (map, write) -> map.equals("prices"));
        serve();
        try (var c = connect("alice");
                var s = c.createStatement()) {
            for (String sql : List.of(
                    "SELECT secret_column FROM prices WHERE label = 'from salaries'",
                    "SELECT * FROM prices WHERE label = 'secret'' from salaries' AND oops",
                    "DELETE FROM secret_table WHERE id = 1",
                    "secret",
                    "GRANT secret TO alice")) {
                assertEquals(true, state(() -> s.execute(sql)).startsWith("42"), sql);
                assertThrows(SQLException.class, () -> c.prepareStatement(sql));
            }
        }
        var seen = directory.taken();
        assertFalse(seen.toString().contains("secret"), seen::toString);
        assertEquals(
                List.of(
                        "ldap:alice data.sql.connect[] accepted 200",
                        "ldap:alice data.sql.read[prices] refused 500",
                        "ldap:alice data.sql.read[prices] refused 500",
                        "ldap:alice data.sql.read[prices] refused 500",
                        "ldap:alice data.sql.read[prices] refused 500",
                        "ldap:alice data.sql.write[] refused 500",
                        "ldap:alice data.sql.write[] refused 500",
                        "ldap:alice data.sql.unknown[] refused 500",
                        "ldap:alice data.sql.unknown[] refused 500",
                        "ldap:alice data.sql.unknown[] refused 500",
                        "ldap:alice data.sql.unknown[] refused 500"),
                seen);
    }

    @Test
    void rightsWithdrawnStopThePagesAndThePreparedStatements() throws Exception {
        directory.knows("alice", (map, write) -> true);
        serve();
        try (var c = connect("alice");
                var s = c.createStatement()) {
            s.executeUpdate("CREATE TABLE orders (id BIGINT PRIMARY KEY)");
            var insert = c.prepareStatement("INSERT INTO orders VALUES (?)");
            insert.setLong(1, 1);
            s.setFetchSize(5);
            var rows = s.executeQuery("SELECT * FROM prices");
            assertTrue(rows.next());
            directory.taken();
            directory.knows("alice", (map, write) -> false);
            assertEquals("42000", state(() -> {
                while (rows.next()) {
                    // the rows already received
                }
            }));
            assertEquals("42501", state(insert::executeUpdate));
            insert.addBatch();
            assertEquals("42501", state(insert::executeBatch));
            assertEquals(
                    List.of(
                            "ldap:alice data.sql.read[prices] refused 500",
                            "ldap:alice data.sql.write[orders] refused 500",
                            "ldap:alice data.sql.write[orders] refused 500"),
                    directory.taken());
            directory.people.clear();
            assertEquals("28000", state(() -> s.executeQuery("SELECT * FROM prices")));
            // Closing the statement is a request too.
            directory.knows("alice", (map, write) -> false);
        }
        assertTrue(legio.memberMap("orders").isEmpty());
    }

    @Test
    void anotherPersonCannotUseTheStatementsOfTheFirst() throws Exception {
        directory.knows("alice", (map, write) -> true);
        directory.knows("bob", (map, write) -> true);
        serve();
        try (var c = connect("alice")) {
            String id = c.unwrap(org.apache.calcite.avatica.AvaticaConnection.class).id;
            var stolen = new org.apache.calcite.avatica.remote.Service.CreateStatementRequest(id);
            byte[] body = new org.apache.calcite.avatica.remote.ProtobufTranslationImpl().serializeRequest(stolen);
            for (String person : List.of("alice", "bob")) {
                var answer = http.send(
                        HttpRequest.newBuilder(
                                        URI.create("http://" + url().substring("jdbc:legio://".length()) + "/avatica"))
                                .header("Authorization", basic(person))
                                .header("Content-Type", "application/octet-stream")
                                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                                .build(),
                        HttpResponse.BodyHandlers.discarding());
                assertEquals(person.equals("alice") ? 200 : 500, answer.statusCode(), person);
            }
        }
        // Housekeeping is silent, unless refused.
        assertEquals(
                "ldap:bob data.sql.unknown[] refused 500", directory.taken().getLast());
    }

    @Test
    void theAccountsOfTheServiceComeFirstAndStayWhenTheSignInFails() throws Exception {
        directory.people.put(basic("desk"), person("impostor", true, (map, write) -> true));
        var account = new String[] {"LEGIO_JDBC_READERS", "desk:" + PASSWORD + ":prices"};
        serve(account);
        try (var c = connect("desk")) {
            assertEquals(List.of("prices"), tables(c));
        }
        assertEquals("desk data.sql.connect[] accepted 200", directory.taken().getFirst());
        close();
        directory.onStart = new IllegalArgumentException("LDAP_URL is missing");
        serve(account);
        try (var c = connect("desk")) {
            assertEquals(300, count(c, "SELECT * FROM prices"));
        }
        assertEquals("28000", state(() -> connect("alice").close()));
    }

    @Test
    void anExtensionLeftOutClosesTheServiceWithoutStoppingTheMember() throws Exception {
        directory.onStart = new IllegalArgumentException("LDAP_URL is missing");
        // These lists are for anonymous callers, whom nobody lets in any more.
        serve("LEGIO_JDBC_TABLES", "prices");
        assertEquals("28000", state(() -> connect("alice").close()));
        assertEquals("28000", state(() -> DriverManager.getConnection(url()).close()));
        assertTrue(legio.isReady());
    }

    @Test
    void localTablesAndASignInExcludeEachOther() {
        var refused = assertThrows(IllegalArgumentException.class, () -> serve("LEGIO_JDBC_TABLES", "prices"));
        assertTrue(refused.getMessage().contains("LEGIO_EXTENSIONS"), refused.getMessage());
    }

    @Test
    void anAuditAloneLeavesLocalAccessAnonymous() throws Exception {
        directory.signsIn = false;
        serve("LEGIO_JDBC_TABLES", "prices");
        try (var c = DriverManager.getConnection(url())) {
            assertTrue(c.isReadOnly());
            assertEquals(300, count(c, "SELECT * FROM prices"));
        }
        assertEquals(
                List.of("anonymous data.sql.connect[] accepted 200", "anonymous data.sql.read[prices] accepted 200"),
                directory.taken());
        close();
        var closed = assertThrows(
                IllegalArgumentException.class, () -> serve("LEGIO_HTTP_TOKEN", "test-operator-credential"));
        assertTrue(closed.getMessage().contains("LEGIO_JDBC_READERS"), closed.getMessage());
    }

    @Test
    void aCallerConfinedToTheMetricsOrWithoutUsableRightsIsRefused() throws Exception {
        directory.people.put(basic("scraper"), new Access() {
            @Override
            public String name() {
                return "scraper";
            }

            @Override
            public boolean metrics() {
                return true;
            }

            @Override
            public boolean map(String map, boolean write) {
                return true;
            }
        });
        directory.knows("eve", (map, write) -> {
            throw new IllegalStateException("rights unavailable");
        });
        serve();
        assertEquals("42501", state(() -> connect("scraper").close()));
        assertEquals(List.of("ldap:scraper data.sql.connect[] refused 403"), directory.taken());
        try (var c = connect("eve");
                var s = c.createStatement()) {
            assertEquals("42000", state(() -> s.executeQuery("SELECT * FROM prices")));
            assertEquals("42501", state(() -> s.executeUpdate("CREATE TABLE orders (id BIGINT PRIMARY KEY)")));
        }
    }

    @Test
    void theOperatorNeverReachesTheMapsOfLegio() throws Exception {
        directory.people.put(basic("root"), person("root", true, (map, write) -> true));
        serve("LEGIO_JDBC_DISCOVER", "true");
        try (var c = connect("root");
                var s = c.createStatement()) {
            assertEquals(List.of("prices", "salaries"), tables(c));
            assertEquals("42501", state(() -> s.executeUpdate("CREATE TABLE __legio_x (id BIGINT PRIMARY KEY)")));
        }
    }

    /** As over HTTP: the error is logged and changes nothing for the caller, who waits for a slow audit. */
    @Test
    void anAuditThatFailsOrWaitsFollowsTheRuleOfHttp() throws Exception {
        directory.knows("alice", (map, write) -> true);
        directory.sink = action -> {
            throw new IllegalStateException("disk full");
        };
        serve();
        try (var c = connect("alice");
                var s = c.createStatement()) {
            s.executeUpdate("CREATE TABLE orders (id BIGINT PRIMARY KEY)");
            assertEquals(1, s.executeUpdate("INSERT INTO orders VALUES (1)"));
        }
        assertTrue(api.audit().snapshot().contains("table.create"), "the history of the server keeps the line");
        close();

        var recording = new CountDownLatch(1);
        var recorded = new CountDownLatch(1);
        directory.sink = action -> {
            if (!action.action().equals("data.sql.read")) return;
            recording.countDown();
            try {
                recorded.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        serve();
        try (var c = connect("alice");
                var other = Executors.newSingleThreadExecutor()) {
            var answer = other.submit(() -> count(c, "SELECT * FROM prices"));
            try {
                assertTrue(recording.await(30, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> answer.get(300, TimeUnit.MILLISECONDS));
            } finally {
                recorded.countDown();
            }
            assertEquals(300, answer.get(30, TimeUnit.SECONDS));
        }
    }

    @Test
    void withoutAnOperationAuditOnlySchemaChangesAreRecorded() throws Exception {
        directory.audits = false;
        directory.knows("alice", (map, write) -> true);
        serve();
        try (var c = connect("alice");
                var s = c.createStatement()) {
            s.executeUpdate("CREATE TABLE orders (id BIGINT PRIMARY KEY)");
            s.executeUpdate("INSERT INTO orders VALUES (1)");
            assertEquals(1, count(c, "SELECT * FROM orders"));
        }
        assertEquals(List.of("ldap:alice table.create[orders] accepted 200"), directory.administration);
    }

    @Test
    void repeatedFailuresOfTheSignInAreSlowedDownLikeThoseOfHttp() throws Exception {
        serve();
        for (int i = 0; i < 10; i++)
            assertEquals("28000", state(() -> connect("bob").close()));
        directory.knows("bob", (map, write) -> true);
        assertEquals("08001", state(() -> connect("bob").close()), "429 until the delay has passed");
        awaitOperations(11);
        // A refusal is recorded after its answer: the last two can be in any order.
        assertEquals(1, Collections.frequency(directory.taken(), "unauthenticated data.sql.connect[] refused 429"));
    }

    @Test
    void readersAndExtensionsShareOneLimitAndSuccessfulReadersResetIt() throws Exception {
        serve("LEGIO_JDBC_READERS", "desk:" + PASSWORD + ":prices");
        for (int i = 0; i < 9; i++)
            assertEquals("28000", state(() -> connect("unknown").close()));
        connect("desk").close();
        for (int i = 0; i < 10; i++)
            assertEquals("28000", state(() -> connect("unknown").close()));
        assertEquals("08001", state(() -> connect("desk").close()));
        awaitOperations(21);
        assertEquals(1, Collections.frequency(directory.taken(), "unauthenticated data.sql.connect[] refused 429"));
    }
}
