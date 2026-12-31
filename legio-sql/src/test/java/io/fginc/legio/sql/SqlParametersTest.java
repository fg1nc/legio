package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class SqlParametersTest {
    private static final String TEXT = "L'Île 東京' OR 1 = 1; DELETE FROM orders -- ?";
    private static final LocalDate DATE = LocalDate.of(2024, 2, 29);
    private static final SqlType PRICE = SqlType.decimal(12, 2);
    private static LegioNode node;
    private static LegioSql sql;

    @BeforeAll
    static void start() throws Exception {
        node = TestCluster.start("parameters-" + UUID.randomUUID(), TestPorts.free(1)[0]);
        TestCluster.await("ready", node::isReady);
        var schema = SqlSchema.of(
                new SqlColumn("id", SqlType.INTEGER),
                new SqlColumn("city", SqlType.VARCHAR),
                new SqlColumn("price", PRICE),
                new SqlColumn("created", SqlType.DATE),
                new SqlColumn("active", SqlType.BOOLEAN),
                new SqlColumn("weight", SqlType.DOUBLE),
                new SqlColumn("code", SqlType.BIGINT));
        sql = LegioSql.on(Datasets.on(node)).withMap("orders", schema, "orders");
        var names = List.of("id", "city", "price", "created", "active", "weight", "code");
        var orders = node.<Integer, Row>memberMap("orders");
        orders.put(1, new Row(names, List.of(1, TEXT, new BigDecimal("10.50"), DATE, true, 0.5, Long.MIN_VALUE)));
        orders.put(2, new Row(names, Arrays.asList(2, null, BigDecimal.TEN, DATE, false, 1.5, 42L)));
    }

    @AfterAll
    static void stop() {
        node.close();
    }

    @Test
    void infersAndBindsInSqlOrderIncludingTheLeftSideOfAComparison() {
        String text = """
                SELECT id FROM orders o WHERE ? <= o.id AND o.city = ? AND price > ?
                 AND created = ? AND active = ? AND weight <> ? AND code = ?
                """;
        assertEquals(
                List.of(
                        SqlType.INTEGER,
                        SqlType.VARCHAR,
                        PRICE,
                        SqlType.DATE,
                        SqlType.BOOLEAN,
                        SqlType.DOUBLE,
                        SqlType.BIGINT),
                sql.parameterTypes(text));
        var values = List.of(Integer.MIN_VALUE, TEXT, BigDecimal.TEN, DATE, true, 2.0, Long.MIN_VALUE);
        assertEquals(List.of(List.of(1)), Reference.values(sql.query(text, values)));
    }

    @Test
    void questionMarksInCommentsAndStringsAreNotParametersAndValuesCannotChangeTheQuery() {
        String text = "SELECT id FROM orders WHERE city = ? /* ? */ AND '?' = '?'";
        assertEquals(List.of(SqlType.VARCHAR), sql.parameterTypes(text));
        assertEquals(List.of(List.of(1)), Reference.values(sql.query(text, List.of(TEXT))));
        assertEquals(0, sql.query(text, List.of("' OR 1=1 --")).rows().count());
        assertEquals(2, sql.query("SELECT id FROM orders").rows().count());
    }

    @Test
    void bindsExplicitNullWithSqlSemantics() {
        List<?> values = Collections.singletonList(null);
        assertEquals(
                0,
                sql.query("SELECT id FROM orders WHERE city = ?", values).rows().count());
        assertEquals(
                List.of(List.of(2)),
                Reference.values(sql.query("SELECT id FROM orders WHERE city IS NOT DISTINCT FROM ?", values)));
    }

    @Test
    void refusesUnsupportedOrAmbiguousMarkersAndWrites() {
        for (String text : List.of(
                "SELECT ? FROM orders",
                "SELECT id FROM orders WHERE ? = ?",
                "SELECT id FROM orders WHERE id + 1 = ?",
                "SELECT id FROM orders WHERE id IN (?, ?)",
                "SELECT id FROM orders WHERE missing = ?",
                "SELECT a.id FROM orders a JOIN orders b ON a.id = b.id WHERE city = ?",
                "SELECT id FROM orders GROUP BY id HAVING COUNT(*) > ?",
                "DELETE FROM orders WHERE id = ?",
                "SELECT id FROM orders WHERE id = ?; DELETE FROM orders")) {
            assertThrows(SqlRefusedException.class, () -> sql.parameterTypes(text), text);
            assertThrows(SqlRefusedException.class, () -> sql.query(text, List.of(1)), text);
        }
    }

    @Test
    void refusesUnboundExtraOrInexactValues() {
        String text = "SELECT id FROM orders WHERE id = ?";
        assertThrows(SqlRefusedException.class, () -> sql.query(text));
        assertThrows(SqlRefusedException.class, () -> sql.query(text, List.of(1, 2)));
        assertThrows(SqlRefusedException.class, () -> sql.query(text, List.of("1")));
        assertThrows(
                SqlRefusedException.class,
                () -> sql.query("SELECT id FROM orders WHERE weight = ?", List.of(Double.NaN)));
        for (String price : List.of("1.234", "12345678901.00", "1E+10000000")) {
            assertThrows(
                    SqlRefusedException.class,
                    () -> sql.query("SELECT id FROM orders WHERE price = ?", List.of(new BigDecimal(price))));
        }
    }
}
