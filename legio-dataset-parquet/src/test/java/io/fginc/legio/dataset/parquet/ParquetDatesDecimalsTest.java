package io.fginc.legio.dataset.parquet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Dates and decimals written, then read back here and by DuckDB. */
class ParquetDatesDecimalsTest {

    @TempDir
    Path dir;

    @ParameterizedTest
    @CsvSource({
        "1, 0, INT32",
        "9, 0, INT32",
        "9, 2, INT32",
        "9, 9, INT32",
        "10, 0, INT64",
        "10, 3, INT64",
        "18, 0, INT64",
        "18, 18, INT64",
        "19, 0, FIXED_LEN_BYTE_ARRAY",
        "19, 4, FIXED_LEN_BYTE_ARRAY",
        "38, 0, FIXED_LEN_BYTE_ARRAY",
        "38, 10, FIXED_LEN_BYTE_ARRAY",
        "38, 38, FIXED_LEN_BYTE_ARRAY"
    })
    void decimalsOfEachPrecision(int precision, int scale, String physical) throws Exception {
        for (boolean repeated : new boolean[] {false, true}) {
            List<Object> values = decimals(precision, scale);
            if (repeated) {
                // A dictionary.
                values.addAll(decimals(precision, scale));
                values.addAll(decimals(precision, scale));
            }
            ParquetSchema.Column column = ParquetSchema.optionalDecimal("x", precision, scale);
            for (boolean v2 : new boolean[] {false, true}) {
                Path file = write(column, values, 1000, v2);
                assertEquals(values, read(file, column, null));
                if (!v2) {
                    duckDb(file, "DECIMAL(" + precision + "," + scale + ")", physical, values);
                }
            }
        }
    }

    /** DuckDB has no decimal beyond 38 digits. */
    @ParameterizedTest
    @ValueSource(ints = {39, 40, 76, 77, 1000})
    void longerDecimals(int precision) throws IOException {
        ParquetSchema.Column column = ParquetSchema.optionalDecimal("x", precision, 7);
        List<Object> values = decimals(precision, 7);
        assertEquals(values, read(write(column, values, 1000, false), column, null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void dates(boolean nullable) throws Exception {
        ParquetSchema.Column column = new ParquetSchema.Column("x", ParquetType.DATE, nullable);
        List<Object> values = new ArrayList<>(List.of(
                LocalDate.EPOCH,
                LocalDate.of(1969, 12, 31),
                LocalDate.of(1582, 10, 4),
                LocalDate.of(1, 1, 1),
                LocalDate.of(-44, 3, 15),
                LocalDate.of(2024, 2, 29),
                LocalDate.of(9999, 12, 31)));
        if (nullable) {
            values.add(3, null);
        }
        Path file = write(column, values, 1000, false);
        assertEquals(values, read(file, column, null));
        duckDb(file, "DATE", "INT32", values);
    }

    @Test
    void theRangeOfDates() throws IOException {
        ParquetSchema.Column column = ParquetSchema.required("x", ParquetType.DATE);
        List<Object> ends = List.of(LocalDate.ofEpochDay(Integer.MIN_VALUE), LocalDate.ofEpochDay(Integer.MAX_VALUE));
        assertEquals(ends, read(write(column, ends, 10, false), column, null));
        for (LocalDate date : List.of(
                LocalDate.ofEpochDay(Integer.MIN_VALUE - 1L),
                LocalDate.ofEpochDay(Integer.MAX_VALUE + 1L),
                LocalDate.MIN,
                LocalDate.MAX)) {
            assertRefused(column, date, "out of its range");
        }
        assertRefused(column, 3, "A DATE column cannot hold java.lang.Integer");
    }

    @Test
    void fewestBytes() {
        assertEquals(9, Stored.bytes(19));
        assertEquals(9, Stored.bytes(21));
        assertEquals(10, Stored.bytes(22));
        assertEquals(16, Stored.bytes(38));
        assertEquals(17, Stored.bytes(39));
        for (int precision = 19; precision <= 1000; precision++) {
            BigInteger max = BigInteger.TEN.pow(precision).subtract(BigInteger.ONE);
            assertEquals(max.toByteArray().length, Stored.bytes(precision));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {4, 12, 25})
    void nothingIsRounded(int precision) throws IOException {
        ParquetSchema.Column column = ParquetSchema.requiredDecimal("x", precision, 2);
        String nines = "9".repeat(precision - 2);
        List<Object> fit = List.of(
                new BigDecimal("1.5"),
                new BigDecimal("1.5000000000000000000000000"),
                new BigDecimal("1E+1"),
                new BigDecimal("0E+2000000000"),
                new BigDecimal("0E-2000000000"),
                new BigDecimal("-" + nines + ".990"),
                BigInteger.TWO,
                3L,
                4,
                (short) 5,
                (byte) 6);
        assertEquals(
                List.of(
                        new BigDecimal("1.50"),
                        new BigDecimal("1.50"),
                        new BigDecimal("10.00"),
                        new BigDecimal("0.00"),
                        new BigDecimal("0.00"),
                        new BigDecimal("-" + nines + ".99"),
                        new BigDecimal("2.00"),
                        new BigDecimal("3.00"),
                        new BigDecimal("4.00"),
                        new BigDecimal("5.00"),
                        new BigDecimal("6.00")),
                read(write(column, fit, 100, false), column, null));
        for (String value : List.of("1.005", "0.001", "-0.001", nines + ".999", "1E-2000000000")) {
            assertRefused(column, new BigDecimal(value), "without rounding");
        }
        for (String value : List.of("1" + "0".repeat(precision - 2), "-1" + nines, "1E+2000000000")) {
            assertRefused(column, new BigDecimal(value), "digits before the decimal point");
        }
        for (Object value : List.of(1.5, 1.5f, "1.5", LocalDate.EPOCH)) {
            assertRefused(
                    column,
                    value,
                    "A DECIMAL column cannot hold " + value.getClass().getName());
        }
    }

    /** A decimal in bytes has the order of the numbers, not that of its bytes. */
    @Test
    void statistics() throws Exception {
        List<Object> values = Arrays.asList(
                new BigDecimal("-300.00"), null, new BigDecimal("-0.01"), new BigDecimal("0.00"), new BigDecimal("7"));
        for (int precision : new int[] {9, 18, 38}) {
            Path file = write(ParquetSchema.optionalDecimal("x", precision, 2), values, 100, false);
            try (Connection connection = DriverManager.getConnection("jdbc:duckdb:");
                    Statement statement = connection.createStatement();
                    ResultSet row = statement.executeQuery("SELECT stats_min_value, stats_max_value, stats_null_count"
                            + " FROM parquet_metadata('" + file + "')")) {
                assertTrue(row.next());
                assertEquals(new BigDecimal("-300.00"), new BigDecimal(row.getString(1)));
                assertEquals(new BigDecimal("7.00"), new BigDecimal(row.getString(2)));
                assertEquals(1, row.getLong(3));
            }
        }
        Stored stored = Stored.written(ParquetSchema.optionalDecimal("x", 30, 0));
        ParquetSchema.Column column = ParquetSchema.optionalDecimal("x", 30, 0);
        Random random = new Random(1);
        for (int i = 0; i < 10_000; i++) {
            BigDecimal a = new BigDecimal(new BigInteger(random.nextInt(99), random)).subtract(BigDecimal.TEN.pow(5));
            BigDecimal b = new BigDecimal(new BigInteger(random.nextInt(99), random)).negate();
            assertEquals(
                    a.compareTo(b),
                    Integer.signum(stored.compare(stored.physical(column, a), stored.physical(column, b))));
        }
    }

    @Test
    void rowGroupsAreSkipped() throws Exception {
        LocalDate start = LocalDate.of(1969, 12, 1);
        for (int precision : new int[] {9, 18}) {
            Path file = dir.resolve("groups" + precision + ".parquet");
            ParquetSchema schema = ParquetSchema.of(
                    ParquetSchema.required("day", ParquetType.DATE),
                    ParquetSchema.requiredDecimal("amount", precision, 2));
            try (ParquetWriter writer =
                    new ParquetWriter(Files.newOutputStream(file), schema, ParquetCodec.SNAPPY, 10)) {
                for (int i = 0; i < 60; i++) {
                    writer.write(List.of(start.plusDays(i), BigDecimal.valueOf(i - 30)));
                }
            }
            try (ParquetFile read = ParquetFile.open(file)) {
                assertEquals(6, read.rowGroups());
                assertEquals(List.of(3), matching(read, Filter.eq("day", start.plusDays(35))));
                assertEquals(List.of(0, 1), matching(read, Filter.lt("day", start.plusDays(20))));
                assertEquals(List.of(3), matching(read, Filter.eq("amount", new BigDecimal("5"))));
                assertEquals(List.of(0), matching(read, Filter.lt("amount", new BigDecimal("-20.5"))));
                assertEquals(List.of(), matching(read, Filter.gt("amount", 29)));
            }
        }
        // Bounds of decimals in bytes are written for others; here, the rows say.
        ParquetSchema.Column wide = ParquetSchema.requiredDecimal("x", 38, 2);
        List<Object> values = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            values.add(BigDecimal.valueOf(i - 30L).setScale(2, RoundingMode.UNNECESSARY));
        }
        Path file = write(wide, values, 10, false);
        assertEquals(List.of(new BigDecimal("-1.00")), read(file, wide, Filter.eq("x", -1)));
        try (Connection connection = DriverManager.getConnection("jdbc:duckdb:");
                Statement statement = connection.createStatement();
                ResultSet row = statement.executeQuery("SELECT count(*), min(x) FROM '" + file + "' WHERE x < -20.5")) {
            assertTrue(row.next());
            assertEquals(10, row.getInt(1));
            assertEquals(new BigDecimal("-30.00"), row.getBigDecimal(2));
        }
    }

    @Test
    void filesOfDuckDbAreCopied() throws Exception {
        Path source = dir.resolve("duckdb.parquet");
        try (Connection connection = DriverManager.getConnection("jdbc:duckdb:");
                Statement statement = connection.createStatement()) {
            statement.execute("COPY (SELECT DATE '1960-01-01' + CAST(i AS INTEGER) AS d,"
                    + " CAST(i - 500 AS DECIMAL(9,2)) AS a, CAST(i - 500 AS DECIMAL(18,3)) AS b,"
                    + " CASE WHEN i % 7 = 0 THEN NULL ELSE CAST(i - 500 AS DECIMAL(38,5)) END AS c"
                    + " FROM range(1000) t(i)) TO '" + source + "' (FORMAT PARQUET)");
            Path copy = dir.resolve("copy.parquet");
            try (ParquetFile file = ParquetFile.open(source);
                    ParquetWriter writer =
                            new ParquetWriter(Files.newOutputStream(copy), file.schema(), ParquetCodec.GZIP, 300)) {
                for (Row row : (Iterable<Row>) () -> file.rows(null)) {
                    writer.write(row);
                }
            }
            for (String query : List.of(
                    "SELECT count(*) FROM (FROM '" + source + "' EXCEPT ALL FROM '" + copy + "')",
                    "SELECT count(*) FROM (FROM '" + copy + "' EXCEPT ALL FROM '" + source + "')")) {
                try (ResultSet row = statement.executeQuery(query)) {
                    assertTrue(row.next());
                    assertEquals(0, row.getInt(1));
                }
            }
            assertEquals(types(statement, source), types(statement, copy));
        }
    }

    @Test
    void schemas() {
        assertEquals(
                new ParquetSchema.Column("x", ParquetType.DECIMAL, true, 4, 2),
                ParquetSchema.optionalDecimal("x", 4, 2));
        assertFalse(ParquetSchema.requiredDecimal("x", 4, 2).nullable());
        assertThrows(IllegalArgumentException.class, () -> ParquetSchema.required("x", ParquetType.DECIMAL));
        assertThrows(IllegalArgumentException.class, () -> ParquetSchema.optionalDecimal("x", 4, 5));
        assertThrows(
                IllegalArgumentException.class, () -> new ParquetSchema.Column("x", ParquetType.INT32, true, 4, 2));
        ParquetSchema tooLong = ParquetSchema.of(ParquetSchema.optionalDecimal("x", 1001, 2));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParquetSink.to("/nowhere", tooLong))
                .getMessage()
                .startsWith("Column x: "));
        assertDoesNotThrow(
                () -> ParquetSink.to("/nowhere", ParquetSchema.of(ParquetSchema.optionalDecimal("x", 1000, 1000))));
    }

    /** The annotations, byte for byte, as the format defines the element of a schema. */
    @Test
    void theOlderAnnotationAndTheNewerOne() throws IOException {
        ParquetSchema.Column column = ParquetSchema.optionalDecimal("x", 38, 6);
        byte[] footer = Files.readAllBytes(write(column, List.of(), 10, false));
        byte[] element = new Thrift.Writer()
                .i32(1, 7)
                .i32(2, 16)
                .i32(3, 1)
                .string(4, "x")
                .i32(6, 5)
                .i32(7, 6)
                .i32(8, 38)
                .struct(10)
                .struct(5)
                .i32(1, 6)
                .i32(2, 38)
                .end()
                .end()
                .end()
                .bytes();
        String all = new String(footer, java.nio.charset.StandardCharsets.ISO_8859_1);
        int at = all.indexOf(new String(element, java.nio.charset.StandardCharsets.ISO_8859_1));
        assertTrue(at > 0);
        assertArrayEquals(element, Arrays.copyOfRange(footer, at, at + element.length));
    }

    private static List<Integer> matching(ParquetFile file, Filter filter) {
        List<Integer> groups = new ArrayList<>();
        for (int i = 0; i < file.rowGroups(); i++) {
            if (file.mightMatch(i, filter)) {
                groups.add(i);
            }
        }
        return groups;
    }

    /** The ends of the type, values around zero, some at random and {@code null}s. */
    private static List<Object> decimals(int precision, int scale) {
        BigInteger max = BigInteger.TEN.pow(precision).subtract(BigInteger.ONE);
        List<Object> values = new ArrayList<>();
        Random random = new Random(precision * 100L + scale);
        for (BigInteger unscaled :
                List.of(max, max.negate(), BigInteger.ZERO, BigInteger.ONE, BigInteger.ONE.negate())) {
            values.add(new BigDecimal(unscaled, scale));
            values.add(null);
        }
        for (int i = 0; i < 40; i++) {
            BigInteger unscaled = new BigInteger(1 + random.nextInt(max.bitLength()), random).mod(max);
            values.add(new BigDecimal(random.nextBoolean() ? unscaled : unscaled.negate(), scale));
        }
        return values;
    }

    private static void assertRefused(ParquetSchema.Column column, Object value, String why) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ParquetWriter writer = new ParquetWriter(out, ParquetSchema.of(column), ParquetCodec.UNCOMPRESSED, 10)) {
            IllegalArgumentException e =
                    assertThrows(IllegalArgumentException.class, () -> writer.write(List.of(value)));
            assertTrue(e.getMessage().startsWith("Column x: ") && e.getMessage().contains(why), e::getMessage);
            assertTrue(e.getMessage().length() < 200, e::getMessage);
            assertEquals(0, writer.rows());
        }
    }

    private Path write(ParquetSchema.Column column, List<Object> values, int rowGroupRows, boolean v2)
            throws IOException {
        Path file = Files.createTempFile(dir, "x", ".parquet");
        try (ParquetWriter writer = new ParquetWriter(
                Files.newOutputStream(file), ParquetSchema.of(column), ParquetCodec.SNAPPY, rowGroupRows, 16, v2)) {
            for (Object value : values) {
                writer.write(Arrays.asList(value));
            }
        }
        return file;
    }

    private static List<Object> read(Path path, ParquetSchema.Column column, Filter filter) throws IOException {
        List<Object> values = new ArrayList<>();
        try (ParquetFile file = ParquetFile.open(path)) {
            assertEquals(ParquetSchema.of(column), file.schema());
            file.rows(filter).forEachRemaining(row -> values.add(row.get("x")));
        }
        return values;
    }

    private static void duckDb(Path file, String type, String physical, List<Object> expected) throws SQLException {
        try (Connection connection = DriverManager.getConnection("jdbc:duckdb:");
                Statement statement = connection.createStatement()) {
            assertEquals(List.of("x " + type + " " + physical), types(statement, file));
            List<Object> values = new ArrayList<>();
            // The driver loses the era of a date.
            String x = type.equals("DATE") ? "CAST(x - DATE '1970-01-01' AS DECIMAL(10, 0))" : "x";
            try (ResultSet rows = statement.executeQuery("SELECT " + x + " FROM '" + file + "'")) {
                while (rows.next()) {
                    BigDecimal value = rows.getBigDecimal(1);
                    values.add(
                            value != null && type.equals("DATE")
                                    ? LocalDate.ofEpochDay(value.longValueExact())
                                    : value);
                }
            }
            assertEquals(expected, values);
        }
    }

    /** Name, SQL type and physical type of each column. */
    private static List<String> types(Statement statement, Path file) throws SQLException {
        List<String> types = new ArrayList<>();
        try (ResultSet rows = statement.executeQuery("DESCRIBE SELECT * FROM '" + file + "'")) {
            while (rows.next()) {
                types.add(rows.getString(1) + " " + rows.getString(2));
            }
        }
        try (ResultSet rows =
                statement.executeQuery("SELECT type FROM parquet_schema('" + file + "') WHERE type IS NOT NULL")) {
            for (int i = 0; rows.next(); i++) {
                types.set(i, types.get(i) + " " + rows.getString(1));
            }
        }
        return types;
    }
}
