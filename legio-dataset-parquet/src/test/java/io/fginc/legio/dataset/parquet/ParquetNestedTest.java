package io.fginc.legio.dataset.parquet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Files with lists, maps and structures: their flat columns are read, the others are named. */
class ParquetNestedTest {

    @TempDir
    Path dir;

    /** Nested columns first, between and last: each flat column must find its own pages and statistics. */
    @Test
    void theFlatColumnsAreReadAroundTheNestedOnes() throws Exception {
        Path path = duckdb("""
                SELECT {'a': i, 'b': [{'c': i}]} AS s, i AS id, ['x', NULL, 'y' || i] AS tags,
                       CASE WHEN i % 3 = 0 THEN NULL ELSE 'city ' || i END AS city,
                       MAP {'k': i, 'l': 2} AS m, i / 2.0::DOUBLE AS amount, [[i]] AS deep
                FROM range(5000) t(i)""");
        try (ParquetFile file = ParquetFile.open(path)) {
            assertEquals(List.of("id", "city", "amount"), file.schema().names());
            assertEquals(
                    List.of("s=STRUCT", "tags=LIST", "m=MAP", "deep=LIST"),
                    file.unreadColumns().entrySet().stream()
                            .map(Map.Entry::toString)
                            .toList());
            assertTrue(file.rowGroups() > 1);
            List<Row> rows = new ArrayList<>();
            file.rows(null).forEachRemaining(rows::add);
            assertEquals(5000, rows.size());
            for (int i = 0; i < rows.size(); i++) {
                assertEquals((long) i, rows.get(i).get("id"));
                assertEquals(i % 3 == 0 ? null : "city " + i, rows.get(i).get("city"));
                assertEquals(i / 2.0, rows.get(i).get("amount"));
            }
            assertTrue(file.mightMatch(0, Filter.lt("amount", 1000.0)));
            assertFalse(file.mightMatch(file.rowGroups() - 1, Filter.lt("amount", 1000.0)));
        }
    }

    @Test
    void askingForANestedColumnFails() throws Exception {
        try (ParquetFile file = ParquetFile.open(duckdb("SELECT 1 AS id, [1] AS Tags"))) {
            for (Runnable asked : List.<Runnable>of(
                    () -> file.rows(List.of("Tags"), null),
                    () -> file.rows(List.of("id", "tags"), null),
                    // Without this, every row would pass: an absent column reads as null.
                    () -> file.rows(0, List.of("id"), Filter.isNull("tags")))) {
                IllegalArgumentException e = assertThrows(IllegalArgumentException.class, asked::run);
                assertTrue(e.getMessage().contains("column Tags is a LIST"), e::getMessage);
            }
            assertThrows(
                    UnsupportedOperationException.class,
                    () -> file.unreadColumns().clear());
        }
    }

    @Test
    void aFileOfNestedColumnsOnlyIsRefused() {
        IOException e = assertThrows(IOException.class, () -> ParquetFile.open(duckdb("SELECT [1] AS tags")));
        assertTrue(e.getMessage().contains("{tags=LIST}"), e::getMessage);
    }

    @Test
    void aRepeatedColumnIsLeftOut() throws IOException {
        try (ParquetFile file = open(2, List.of(element("r", 2, 0), element("x", 0, 0)))) {
            assertEquals(Map.of("r", "REPEATED"), file.unreadColumns());
            assertEquals(List.of("x"), file.schema().names());
        }
    }

    @Test
    void aSchemaWhoseCountsAreWrongIsMalformed() {
        malformed(1, List.of(group("g", 3), element("x", 0, 0)));
        malformed(2, List.of(element("x", 0, 0)));
        malformed(1, List.of(element("x", 0, 0), element("y", 0, 0)));
        malformed(2, List.of(group("g", Integer.MAX_VALUE), element("x", 0, 0)));
        malformed(2, List.of(group("g", -1), element("x", 0, 0)));
        malformed(Integer.MAX_VALUE, List.of(element("x", 0, 0)));
        malformed(-1, List.of(element("x", 0, 0)));
        // The same name twice, flat and nested, then nested twice.
        malformed(2, List.of(group("x", 1), element("y", 0, 0), element("x", 0, 0)));
        malformed(3, List.of(element("r", 2, 0), element("r", 2, 0), element("x", 0, 0)));
    }

    private void malformed(int children, List<Consumer<Thrift.Writer>> elements) {
        IOException e = assertThrows(IOException.class, () -> open(children, elements));
        assertInstanceOf(ParquetFormatException.class, e, e::getMessage);
    }

    /** A file without rows. */
    private ParquetFile open(int children, List<Consumer<Thrift.Writer>> elements) throws IOException {
        Thrift.Writer footer = new Thrift.Writer().i32(1, 1).list(2, Thrift.STRUCT, elements.size() + 1);
        footer.element().string(4, "schema").i32(5, children).end();
        elements.forEach(e -> e.accept(footer));
        footer.i64(3, 0).list(4, Thrift.STRUCT, 0);
        return ParquetFile.open(Files.write(
                dir.resolve("schema.parquet"),
                ParquetHostileFileTest.bytes(new byte[0], footer.end().bytes())));
    }

    private static Consumer<Thrift.Writer> element(String name, int repetition, int children) {
        return w -> w.element()
                .i32(1, 2)
                .i32(3, repetition)
                .string(4, name)
                .i32(5, children)
                .end();
    }

    private static Consumer<Thrift.Writer> group(String name, int children) {
        return w -> w.element().i32(3, 1).string(4, name).i32(5, children).end();
    }

    private Path duckdb(String select) throws SQLException {
        Path path = dir.resolve("nested.parquet");
        try (Connection connection = DriverManager.getConnection("jdbc:duckdb:");
                Statement statement = connection.createStatement()) {
            statement.execute("COPY (" + select + ") TO '" + path + "' (FORMAT parquet, ROW_GROUP_SIZE 2048)");
        }
        return path;
    }
}
