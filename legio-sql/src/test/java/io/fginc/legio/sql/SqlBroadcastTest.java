package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.parquet.ParquetSource;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Joins that copy a small Parquet table to the members, compared with DuckDB's and with those that shuffle both. */
class SqlBroadcastTest {

    private static final SqlSchema SALES = SqlSchema.of(
            new SqlColumn("id", SqlType.INTEGER),
            new SqlColumn("shop", SqlType.BIGINT),
            new SqlColumn("amount", SqlType.decimal(10, 2)));

    private static final SqlSchema SHOPS = SqlSchema.of(
            new SqlColumn("number", SqlType.INTEGER),
            new SqlColumn("city", SqlType.VARCHAR),
            new SqlColumn("tier", SqlType.INTEGER));

    private static LegioNode node;
    private static Reference reference;
    private static LegioSql sql;

    @TempDir
    static Path dir;

    /** Sales of shops 0 to 39 or of none; shops 20 to 59, one in ten twice, and one without a number. */
    @BeforeAll
    static void start() throws Exception {
        reference = new Reference();
        reference.execute("CREATE TABLE sales AS SELECT i::INTEGER AS id,"
                + " CASE WHEN i % 13 = 0 THEN NULL ELSE i % 40 END::BIGINT AS shop,"
                + " (i * 1.25)::DECIMAL(10, 2) AS amount FROM range(2000) t(i)");
        reference.execute("CREATE TABLE shops AS SELECT i::INTEGER AS number, 'city ' || (i % 7) AS city,"
                + " (i % 5)::INTEGER AS tier FROM range(20, 60) t(i) UNION ALL"
                + " SELECT i::INTEGER, NULL, 9 FROM range(20, 60, 10) t(i) UNION ALL SELECT NULL, 'nowhere', 1");
        reference.execute("CREATE TABLE nothing AS SELECT * FROM shops WHERE FALSE");
        reference.execute("CREATE TABLE stories AS SELECT number, repeat(coalesce(city, '-'), 500) AS city, tier"
                + " FROM shops");
        node = TestCluster.start("sql-broadcast-" + UUID.randomUUID(), TestPorts.free(1)[0]);
        TestCluster.await("ready", node::isReady);
        sql = LegioSql.on(Datasets.on(node));
        for (String table : List.of("sales", "shops", "nothing", "stories")) {
            Path file = dir.resolve(table + ".parquet");
            reference.execute("COPY " + table + " TO '" + file + "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
            sql = sql.withTable(table, table.equals("sales") ? SALES : SHOPS, ParquetSource.of(file.toString()));
        }
        int i = 0;
        for (Row row : sql.query("SELECT * FROM shops").rows().collect()) {
            node.<Integer, Row>memberMap("shops").put(i++, row);
        }
        sql = sql.withMap("shop_map", SHOPS, "shops");
        reference.execute("CREATE TABLE shop_map AS SELECT * FROM shops");
    }

    @AfterAll
    static void stop() throws SQLException {
        node.close();
        reference.close();
    }

    @Test
    void theSmallTableIsCopiedUnlessItsRowsAreAllKept() throws SQLException {
        for (String on : List.of(
                "shop = number", "shop = number AND amount > 100", "shop = number AND tier > 1", "shop = tier * 7")) {
            for (String where : List.of("", " WHERE tier = 1", " WHERE city IS NULL", " WHERE amount < 500")) {
                for (String table : List.of("shops", "nothing", "stories")) {
                    String select = "SELECT id, city, tier FROM ";
                    assertJoin("broadcast join", select + "sales JOIN " + table + " ON " + on + where);
                    assertJoin("broadcast join", select + table + " JOIN sales ON " + on + where);
                    assertJoin("broadcast left join", select + "sales LEFT JOIN " + table + " ON " + on + where);
                    assertJoin("broadcast left join", select + table + " RIGHT JOIN sales ON " + on + where);
                    // The other way, sales are what can be copied, and they fit too.
                    assertJoin("broadcast left join", select + table + " LEFT JOIN sales ON " + on + where);
                    assertJoin(null, select + "sales FULL JOIN " + table + " ON " + on + where);
                }
            }
        }
        assertJoin("broadcast join", "SELECT id, city FROM sales JOIN shops ON shop = number AND id > tier * 50");
        assertJoin(null, "SELECT id, city FROM sales LEFT JOIN shops ON shop = number AND id > tier * 50");
    }

    @Test
    void theSmallerOfTwoTablesThatFitIsCopied() throws SQLException {
        for (String from : List.of("sales JOIN shops", "shops JOIN sales")) {
            String plan = assertJoin("broadcast join", "SELECT id, city FROM " + from + " ON shop = number");
            // The first stage makes what is copied, the second one reads the rest.
            assertTrue(plan.lines().findFirst().orElseThrow().contains("shops.parquet"), plan);
        }
    }

    @Test
    void aTableOfUnknownSizeIsNeverCopiedButCanBeJoinedToACopy() throws SQLException {
        assertJoin("broadcast join", "SELECT id, m.city FROM sales JOIN shop_map m ON shop = m.number");
        String plan = assertJoin(
                "broadcast left join",
                "SELECT m.city, s.tier FROM shop_map m LEFT JOIN shops s ON m.number = s.number");
        assertTrue(plan.lines().findFirst().orElseThrow().contains("shops.parquet"), plan);
        assertJoin(null, "SELECT id, m.city FROM sales LEFT JOIN shop_map m ON shop = m.number");
        // Nor is what another join gives.
        plan = assertJoin(
                "left join of shuffles",
                "SELECT m.city, id FROM shop_map m LEFT JOIN (sales JOIN shops s ON shop = s.number)"
                        + " ON m.number = s.number");
        assertTrue(plan.contains("broadcast join"), plan);
    }

    @Test
    void severalTablesAreCopiedForOneQuery() throws SQLException {
        String plan = assertJoin(
                "broadcast",
                "SELECT a.city, b.tier, COUNT(*) AS n, SUM(amount) AS total FROM sales JOIN shops a ON shop = a.number"
                        + " LEFT JOIN shops b ON shop = b.number AND b.tier > 1 GROUP BY a.city, b.tier");
        assertTrue(plan.contains("broadcast left join of broadcast join"), plan);
    }

    @Test
    void theLimitDecidesAndZeroTurnsItOff() {
        String query = "SELECT id, city FROM sales JOIN shops ON shop = number";
        assertFalse(sql.withBroadcastLimit(0).query(query).rows().explain().contains("broadcast"));
        assertFalse(sql.withBroadcastLimit(1_000).query(query).rows().explain().contains("broadcast"));
        assertFalse(sql.withBroadcastLimit(0)
                .query("SELECT id, city FROM sales JOIN nothing ON shop = number")
                .rows()
                .explain()
                .contains("broadcast"));
        assertTrue(sql.withBroadcastLimit(10_000)
                .query(query)
                .rows()
                .explain()
                .contains("(10000 bytes at most, else join)"));
        assertThrows(IllegalArgumentException.class, () -> sql.withBroadcastLimit(-1));
        assertThrows(IllegalArgumentException.class, () -> sql.withBroadcastLimit(1L << 31));
    }

    /** The texts are far longer than expected. */
    @Test
    void aTableThatTurnsOutTooLargeIsJoinedByShuffles() throws SQLException {
        LegioSql small = sql.withBroadcastLimit(10_000);
        for (String join : List.of("JOIN", "LEFT JOIN")) {
            String query = "SELECT id, city FROM sales " + join + " stories ON shop = number";
            Dataset<Row> rows = small.query(query).rows();
            assertTrue(rows.explain().contains("broadcast"), rows::explain);
            assertEquals(reference.query(query), Reference.values(rows.collect()));
            var ran = Datasets.on(node).jobDiagnostics().getFirst().stages();
            assertTrue(ran.get(2).explanation().contains("join of shuffles"), ran::toString);
        }
    }

    /** @return the plan */
    private static String assertJoin(String expected, String query) throws SQLException {
        Dataset<Row> rows = sql.query(query).rows();
        String plan = rows.explain();
        assertEquals(expected != null, plan.contains(expected == null ? "broadcast" : expected), query + "\n" + plan);
        List<List<Object>> reference = SqlBroadcastTest.reference.query(query);
        assertEquals(reference, Reference.values(rows.collect()), query);
        assertEquals(reference, Reference.values(sql.withBroadcastLimit(0).query(query)), query);
        return plan;
    }
}
