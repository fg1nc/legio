package io.fginc.legio.dataset.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Tables of an in-memory H2 database read and written by datasets on two real nodes in this JVM. */
class JdbcTest {

    private static final int ORDERS = 1_000;
    private static final List<String> CITIES = List.of("Lyon", "Paris", "Nantes");
    private static final String URL = "jdbc:h2:mem:legio-jdbc-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
    private static final JdbcConnector DB = JdbcConnector.url(URL);
    private static LegioNode a;
    private static LegioNode b;
    private static Connection keepAlive;

    @Test
    void cancellingDuringConnectReleasesTheLateConnectionWithoutExecuting() throws Exception {
        var opening = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var closed = new CountDownLatch(1);
        var executed = new CountDownLatch(1);
        JdbcConnector slow = () -> {
            opening.countDown();
            // A driver may consume an interrupt and still return a usable connection.
            while (true) {
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) throw new SQLException("not released");
                    break;
                } catch (InterruptedException ignored) {
                    // still connecting
                }
            }
            Connection db = DB.connect();
            return (Connection) Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                        if (method.getName().equals("prepareStatement")) executed.countDown();
                        try {
                            return method.invoke(db, args);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        } finally {
                            if (method.getName().equals("close")) closed.countDown();
                        }
                    });
        };
        var source = JdbcSource.query(slow, "SELECT 1");
        var read = new FutureTask<>(() -> assertThrows(
                SQLException.class, () -> source.read(source.splits().getFirst(), null, TASK)));
        Thread reader = Thread.startVirtualThread(read);
        try {
            assertTrue(opening.await(5, TimeUnit.SECONDS));
            reader.interrupt();
            assertEquals("The read was cancelled", read.get(5, TimeUnit.SECONDS).getMessage());
        } finally {
            release.countDown();
        }
        assertTrue(closed.await(5, TimeUnit.SECONDS));
        assertEquals(1, executed.getCount());
    }

    /** Drivers ignore the interruption of the task's thread: without help the database would go on. */
    @Test
    void aCancelledReadStopsItsStatement() throws Exception {
        JdbcSource slow =
                JdbcSource.query(DB, "SELECT COUNT(*) AS n FROM SYSTEM_RANGE(1, 1000000000000) WHERE MOD(x, 7) = 8");
        var job = Datasets.on(a).read(slow).collectTracked();
        String running =
                "SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS WHERE EXECUTING_STATEMENT LIKE '%1000000000000%'"
                        + " AND SESSION_ID <> SESSION_ID()";
        await(running, 1);
        job.result().cancel(true);
        await(running, 0);
        await("SELECT COUNT(*) - 2 FROM INFORMATION_SCHEMA.SESSIONS", 0); // this one and the one kept
    }

    private static void await(String count, int expected) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        try (Connection connection = DB.connect();
                PreparedStatement query = connection.prepareStatement(count)) {
            while (true) {
                try (ResultSet rows = query.executeQuery()) {
                    rows.next();
                    if (rows.getInt(1) == expected) {
                        return;
                    }
                    assertTrue(System.nanoTime() < deadline, count + ": " + rows.getInt(1));
                }
                Thread.sleep(50);
            }
        }
    }

    @BeforeAll
    static void start() throws Exception {
        keepAlive = DB.connect();
        try (Statement s = keepAlive.createStatement()) {
            s.executeUpdate("CREATE TABLE orders (id BIGINT, city VARCHAR(20), amount DOUBLE, sold_on DATE)");
            s.executeUpdate("CREATE TABLE copy (id BIGINT, city VARCHAR(20), amount DOUBLE, sold_on DATE)");
        }
        try (PreparedStatement insert = keepAlive.prepareStatement("INSERT INTO orders VALUES (?, ?, ?, ?)")) {
            for (int i = 0; i < ORDERS; i++) {
                insert.setObject(1, i % 100 == 99 ? null : (long) i - 50); // ids below 0, above 900, and nulls
                insert.setString(2, i % 7 == 0 ? null : CITIES.get(i % 3));
                insert.setDouble(3, i % 50 + 0.5);
                insert.setObject(4, LocalDate.of(2024, 1, 1).plusDays(i % 365));
                insert.addBatch();
            }
            insert.executeBatch();
        }
        String cluster = "jdbc-" + UUID.randomUUID();
        int[] ports = {TestPorts.one(), TestPorts.one()};
        a = node(cluster, ports[0], ports);
        b = node(cluster, ports[1], ports);
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!(a.isReady()
                && b.isReady()
                && a.members().size() == 2
                && b.members().size() == 2)) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("no cluster of 2");
            }
            Thread.sleep(20);
        }
    }

    @AfterAll
    static void stop() throws SQLException {
        b.close();
        a.close();
        keepAlive.close();
    }

    @Test
    void jdbcIsRequiredForBothReadingAndWriting() {
        var required = Set.of(new Capability("dataset.jdbc", 1));
        assertEquals(required, JdbcSource.table(DB, "orders").requirements());
        assertEquals(required, JdbcSink.into(DB, "copy").requirements());
    }

    @Test
    void descriptionsOmitConnectionDetails() {
        String url = "jdbc:example://user:exampleSecret@localhost/db?password=exampleSecret";
        JdbcConnector db = JdbcConnector.url(url);
        assertFalse(db.toString().contains("exampleSecret"));
        assertFalse(JdbcSource.table(db, "orders").toString().contains("exampleSecret"));
        assertFalse(JdbcSink.into(db, "orders").toString().contains("exampleSecret"));
        assertEquals(url, ((JdbcConnector.Url) db).url());
    }

    @Test
    void rangesOfAColumnReadEveryRowOnceNullsAndOutliersIncluded() {
        Dataset<Row> orders = Datasets.on(a).read(JdbcSource.table(DB, "orders").partitionedBy("id", 100, 900, 4));

        assertEquals(4, orders.partitions());
        assertEquals(ORDERS, orders.count());
        List<Object> ids = orders.map(r -> r.get("ID")).collect();
        assertEquals(ORDERS, ids.size());
        Set<Object> distinct = new HashSet<>(ids);
        assertEquals(ORDERS - 9, distinct.size(), "every id once, the 10 nulls as one");
        assertEquals(10, ids.stream().filter(java.util.Objects::isNull).count(), "the nulls, in the first range");
    }

    @Test
    void wideBigintRangesNeverReturnTheSameRowTwice() throws SQLException {
        try (Statement s = keepAlive.createStatement()) {
            s.executeUpdate("CREATE TABLE wide_ids (id BIGINT)");
            s.executeUpdate("INSERT INTO wide_ids VALUES (NULL), (-1), (0), (7000000000000000000)");
        }
        JdbcSource wide = JdbcSource.table(DB, "wide_ids").partitionedBy("id", Long.MIN_VALUE, 1L << 62, 4);
        List<Object> ids = Datasets.on(a).read(wide).map(r -> r.get("ID")).collect();
        assertEquals(4, ids.size(), ids::toString);
        assertEquals(
                new HashSet<>(java.util.Arrays.asList(null, -1L, 0L, 7_000_000_000_000_000_000L)), new HashSet<>(ids));
    }

    @Test
    void bigintCutsKeepTheLowBitsAcrossTheFullDomain() {
        JdbcSource wide = JdbcSource.table(DB, "orders").partitionedBy("id", Long.MIN_VALUE, Long.MAX_VALUE, 2);
        assertEquals(List.of(new JdbcSource.Range(0, null, -1L), new JdbcSource.Range(1, -1L, null)), wide.splits());
        JdbcSource positive = JdbcSource.table(DB, "orders").partitionedBy("id", 0, Long.MAX_VALUE, 2);
        assertEquals(Long.MAX_VALUE / 2, positive.splits().getFirst().to());
    }

    @Test
    void filtersOnPlainColumnsBecomeTheQuerysWhere() {
        Filter filter = Filter.and(
                Filter.or(Filter.eq("city", "Lyon"), Filter.eq("city", "Nantes")),
                Filter.not(Filter.lt("amount", 40)),
                Filter.ge("sold_on", LocalDate.of(2024, 6, 1)));
        Dataset<Row> big = Datasets.on(a)
                .read(JdbcSource.table(DB, "orders").partitionedBy("id", 0, 1_000, 3))
                .where(filter);

        String plan = big.explain();
        assertTrue(
                plan.contains("jdbc table 'orders' by id (3 ranges) where (city = 'Lyon' or city = 'Nantes')"), plan);
        assertFalse(plan.contains("→ where"), "nothing left to filter after the read: " + plan);
        long expected = 0;
        for (int i = 0; i < ORDERS; i++) {
            String city = i % 7 == 0 ? null : CITIES.get(i % 3);
            boolean match = ("Lyon".equals(city) || "Nantes".equals(city))
                    && i % 50 + 0.5 >= 40
                    && !LocalDate.of(2024, 1, 1).plusDays(i % 365).isBefore(LocalDate.of(2024, 6, 1));
            expected += match ? 1 : 0;
        }
        assertTrue(expected > 0);
        List<Row> rows = big.collect();
        assertEquals(expected, rows.size());
        assertTrue(rows.stream().allMatch(filter::test), "the database kept what the filter keeps");
        assertTrue(rows.getFirst().get("sold_on") instanceof LocalDate, "dates come as java.time values");
    }

    @Test
    void aQueryIsFilteredAsASubquery() {
        Dataset<Row> twice = Datasets.on(a)
                .read(JdbcSource.query(DB, "SELECT id, amount * 2 AS twice FROM orders"))
                .where(Filter.lt("twice", 2));
        assertEquals(ORDERS / 50, twice.count());
    }

    @Test
    void onlyPlainNamesAndBindableConstantsGoToTheDatabase() {
        JdbcSource source = JdbcSource.table(DB, "orders");
        assertTrue(source.accepts(Filter.eq("city", "Lyon")));
        assertFalse(source.accepts(Filter.eq("city; DROP TABLE orders", "Lyon")));
        assertFalse(source.accepts(Filter.or(Filter.eq("city", "Lyon"), Filter.eq("id", UUID.randomUUID()))));
        assertThrows(IllegalArgumentException.class, () -> JdbcSource.table(DB, "orders; DROP TABLE orders"));
    }

    @Test
    void aWriteInsertsEachPartitionOnceInOneTransaction() throws SQLException {
        long written = Datasets.on(b)
                .read(JdbcSource.table(DB, "orders").partitionedBy("id", 0, 1_000, 5))
                .where(Filter.eq("city", "Paris"))
                .write(JdbcSink.into(DB, "copy"));

        long paris = 0;
        for (int i = 0; i < ORDERS; i++) {
            paris += i % 7 != 0 && i % 3 == 1 ? 1 : 0;
        }
        assertEquals(paris, written);
        assertEquals(paris, count("SELECT COUNT(*) FROM copy WHERE city = 'Paris'"));
        assertEquals(5, count("SELECT COUNT(*) FROM legio_commits WHERE part >= 0"), "a marker per partition");
        assertEquals(paris, count("SELECT SUM(row_count) FROM legio_commits"));
    }

    @Test
    void aSecondAttemptAtAPartitionInsertsNothing() throws SQLException {
        JdbcSink sink = JdbcSink.into(DB, "copy").commitTable("again_commits");
        sink.prepare("w", 1);
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            rows.add(Row.of(List.of("id", "city"), 10_000L + i, "Brest"));
        }

        sink.write("w", 0, rows.iterator(), TASK);
        sink.write("w", 0, rows.iterator(), TASK);
        sink.write("other", 0, rows.subList(0, 1).iterator(), TASK);

        assertEquals(4, count("SELECT COUNT(*) FROM copy WHERE city = 'Brest'"));
        assertEquals(2, count("SELECT COUNT(*) FROM again_commits WHERE part >= 0"));
    }

    /**
     * PostgreSQL, among others, ignores the fetch size and sends the whole result at once unless the
     * query runs in a transaction: a read turns auto-commit off, and gives the connection back as it was.
     */
    @Test
    void aReadRunsInATransactionSoThatTheFetchSizeHolds() throws Exception {
        List<String> seen = new ArrayList<>();
        JdbcConnector watched = () -> {
            Connection connection = DB.connect();
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                        if (method.getName().equals("prepareStatement")) {
                            seen.add("query, auto-commit " + connection.getAutoCommit());
                        } else if (method.getName().equals("close")) {
                            seen.add("close, auto-commit " + connection.getAutoCommit());
                        }
                        try {
                            return method.invoke(connection, args);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
        };
        JdbcSource source = JdbcSource.table(watched, "orders");
        Iterator<Row> rows = source.read(new JdbcSource.Range(0, null, null), null, TASK);
        int count = 0;
        while (rows.hasNext()) {
            rows.next();
            count++;
        }
        assertEquals(ORDERS, count);
        assertEquals(List.of("query, auto-commit false", "close, auto-commit true"), seen);
    }

    @Test
    void aLostCommitReplyIsDeduplicatedOnlyForTheSameWriteAndPartition() throws SQLException {
        JdbcSink sink = JdbcSink.into(DB, "copy").commitTable("lost_reply");
        sink.prepare("run1", 2);
        List<Row> rows = List.of(Row.of(List.of("id", "city"), 8888L, "Nice"));
        JdbcConnector interrupted = () -> {
            Connection connection = DB.connect();
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                        try {
                            Object result = method.invoke(connection, args);
                            if (method.getName().equals("commit")) {
                                throw new SQLException("lost commit reply", "08007");
                            }
                            return result;
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
        };
        JdbcSink first = JdbcSink.into(interrupted, "copy").commitTable("lost_reply");
        SQLException failure = assertThrows(SQLException.class, () -> first.write("run1", 0, rows.iterator(), TASK));
        assertEquals("08007", failure.getSQLState());
        assertEquals(1, count("SELECT COUNT(*) FROM copy WHERE city = 'Nice'"));
        assertEquals(1, count("SELECT row_count FROM lost_reply WHERE write_id = 'run1' AND part = 0"));

        sink.write("run1", 0, rows.iterator(), TASK);
        assertEquals(1, count("SELECT COUNT(*) FROM copy WHERE city = 'Nice'"));
        sink.write("run1", 1, rows.iterator(), TASK);
        sink.write("run2", 0, rows.iterator(), TASK);
        assertEquals(3, count("SELECT COUNT(*) FROM copy WHERE city = 'Nice'"));
        assertEquals(3, count("SELECT COUNT(*) FROM lost_reply WHERE part >= 0"));
    }

    @Test
    void anotherIntegrityConstraintDoesNotProveThisPartitionWasCommitted() throws SQLException {
        try (Statement s = keepAlive.createStatement()) {
            s.executeUpdate("CREATE TABLE distinct_parts (write_id VARCHAR(128), part INT, row_count BIGINT,"
                    + " PRIMARY KEY(write_id,part), UNIQUE(part))");
        }
        JdbcSink sink = JdbcSink.into(DB, "copy").commitTable("distinct_parts");
        List<Row> rows = List.of(Row.of(List.of("id", "city"), 9999L, "Lille"));
        sink.write("first", 0, rows.iterator(), TASK);
        SQLException failure = assertThrows(SQLException.class, () -> sink.write("new", 0, rows.iterator(), TASK));
        assertEquals("23505", failure.getSQLState());
        assertEquals(0, count("SELECT COUNT(*) FROM distinct_parts WHERE write_id = 'new'"));
        assertEquals(1, count("SELECT COUNT(*) FROM copy WHERE city = 'Lille'"));
    }

    private static long count(String sql) throws SQLException {
        try (Statement s = keepAlive.createStatement();
                ResultSet r = s.executeQuery(sql)) {
            r.next();
            return r.getLong(1);
        }
    }

    /** A task context for calling a sink directly. */
    private static final TaskContext TASK = new TaskContext() {
        @Override
        public LegioNode legio() {
            return a;
        }

        @Override
        public Member member() {
            return a.localMember();
        }

        @Override
        public <K, V> LegioMap<K, V> map(String name) {
            return a.memberMap(name);
        }
    };

    private static LegioNode node(String cluster, int port, int... seeds) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seeds) {
            builder.seeds("127.0.0.1:" + seed);
        }
        return LegioNode.start(builder.build());
    }
}
