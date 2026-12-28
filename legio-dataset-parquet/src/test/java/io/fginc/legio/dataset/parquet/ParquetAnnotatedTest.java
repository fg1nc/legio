package io.fginc.legio.dataset.parquet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Columns whose values are not those of their physical type: dates and decimals, in files built by hand. */
class ParquetAnnotatedTest {

    private static final int INT32 = 1;
    private static final int INT64 = 2;
    private static final int INT96 = 3;
    private static final int BYTE_ARRAY = 6;
    private static final int FIXED = 7;

    private static final Consumer<Thrift.Writer> DATE = e -> e.i32(6, 6);

    @TempDir
    Path dir;

    @Test
    void datesBeforeAndAfter1970() throws IOException {
        List<LocalDate> dates = List.of(
                LocalDate.of(1582, 10, 4),
                LocalDate.of(1969, 12, 31),
                LocalDate.EPOCH,
                LocalDate.of(2026, 12, 25),
                LocalDate.ofEpochDay(Integer.MIN_VALUE),
                LocalDate.ofEpochDay(Integer.MAX_VALUE));
        byte[] page = ints(dates.stream().map(d -> (int) d.toEpochDay()).toArray(Integer[]::new));
        for (Consumer<Thrift.Writer> date :
                List.of(DATE, e -> e.struct(10).struct(6).end().end())) {
            try (ParquetFile file = open(INT32, date, page, dates.size(), s -> {})) {
                assertEquals(
                        new ParquetSchema.Column("x", ParquetType.DATE, false),
                        file.schema().columns().getFirst());
                assertEquals(dates, values(file, null));
                assertEquals(
                        dates.subList(0, 2),
                        values(file, Filter.lt("x", LocalDate.EPOCH)).subList(0, 2));
                assertTrue(file.annotation("x").isEmpty());
            }
        }
    }

    @Test
    void decimalsInEachPhysicalType() throws IOException {
        try (ParquetFile file = open(INT32, decimal(9, 2), ints(-999_999_999, -1, 0, 1050), 4, s -> {})) {
            assertEquals(decimals("-9999999.99", "-0.01", "0.00", "10.50"), values(file, null));
            assertEquals(
                    new ParquetSchema.Column("x", ParquetType.DECIMAL, false, 9, 2),
                    file.schema().columns().getFirst());
        }
        byte[] longs = Plain.encode(Stored.as(ParquetType.INT64), List.of(-999_999_999_999_999_999L, 5L));
        try (ParquetFile file = open(INT64, decimal(18, 18), longs, 2, s -> {})) {
            assertEquals(decimals("-0.999999999999999999", "0.000000000000000005"), values(file, null));
        }
        // As few bytes as each value needs, or more.
        byte[] arrays = Plain.encode(
                Stored.as(ParquetType.BINARY), List.of(bytes(-1), bytes(128), new byte[] {0, 0, 5}, bytes(-129)));
        try (ParquetFile file = open(BYTE_ARRAY, decimal(30, 1), arrays, 4, s -> {})) {
            assertEquals(decimals("-0.1", "12.8", "0.5", "-12.9"), values(file, null));
        }
        byte[] fixed = {0x7F, (byte) 0xFF, (byte) 0x80, 0, (byte) 0xFF, (byte) 0xFF};
        try (ParquetFile file = open(FIXED, 2, decimal(4, 0), fixed, 3, s -> {})) {
            assertEquals(decimals("32767", "-32768", "-1"), values(file, null));
        }
        Consumer<Thrift.Writer> logical =
                e -> e.struct(10).struct(5).i32(1, 3).i32(2, 9).end().end();
        try (ParquetFile file = open(INT32, logical, ints(1), 1, s -> {})) {
            assertEquals(decimals("0.001"), values(file, null));
        }
    }

    @Test
    void statisticsOfNumbersExcludeRowGroupsByValue() throws IOException {
        // Both the older fields and the newer ones: numbers are signed in either.
        for (int[] fields : new int[][] {{2, 1}, {6, 5}}) {
            try (ParquetFile file = open(INT32, decimal(9, 2), ints(-250, 1050), 2, stats(fields, -250, 1050))) {
                assertFalse(file.mightMatch(0, Filter.gt("x", new BigDecimal("10.5"))));
                assertTrue(file.mightMatch(0, Filter.ge("x", new BigDecimal("10.5"))));
                assertFalse(file.mightMatch(0, Filter.lt("x", -2.5)));
                assertTrue(file.mightMatch(0, Filter.lt("x", -2)));
                // The physical value, not the one of the column.
                assertFalse(file.mightMatch(0, Filter.eq("x", 1050)));
            }
            try (ParquetFile file = open(INT32, DATE, ints(-10, 20), 2, stats(fields, -10, 20))) {
                assertTrue(file.mightMatch(0, Filter.eq("x", LocalDate.of(1969, 12, 22))));
                assertFalse(file.mightMatch(0, Filter.eq("x", LocalDate.of(1969, 12, 21))));
                assertFalse(file.mightMatch(0, Filter.gt("x", LocalDate.of(1970, 1, 21))));
                // Not a date: the rows say so.
                assertTrue(file.mightMatch(0, Filter.gt("x", 100)));
                assertThrows(IllegalArgumentException.class, () -> values(file, Filter.gt("x", 100)));
            }
        }
    }

    /** Ordered as unsigned bytes, -1 is the maximum; cut to a byte, 300 is 1. */
    @Test
    void statisticsOfDecimalsInBytesExcludeNothing() throws IOException {
        byte[] fixed = {(byte) 0xFF, (byte) 0xFF, 0, 1, 1, 44};
        for (int[] fields : new int[][] {{2, 1}, {6, 5}}) {
            for (byte[][] bounds :
                    new byte[][][] {{{0, 1}, {(byte) 0xFF, (byte) 0xFF}}, {{(byte) 0xFF}, {1}}, {{0, 1}, {0, 1}}}) {
                Consumer<Thrift.Writer> stats = s -> {
                    if (fields[0] == 2) {
                        s.binary(1, bounds[1]).binary(2, bounds[0]);
                    } else {
                        s.binary(5, bounds[1]).binary(6, bounds[0]);
                    }
                };
                try (ParquetFile file = open(FIXED, 2, decimal(4, 0), fixed, 3, stats)) {
                    for (int value : new int[] {-1, 1, 300}) {
                        assertEquals(List.of(BigDecimal.valueOf(value)), values(file, Filter.eq("x", value)));
                    }
                    assertEquals(decimals("300"), values(file, Filter.gt("x", 1)));
                    assertEquals(decimals("-1"), values(file, Filter.lt("x", 0)));
                }
            }
        }
    }

    @Test
    void aGroupOfNullsOnlyIsExcluded() throws IOException {
        Consumer<Thrift.Writer> onlyNulls = s -> s.i64(3, 2);
        try (ParquetFile file = open(FIXED, 2, decimal(4, 0), new byte[4], 2, onlyNulls)) {
            assertFalse(file.mightMatch(0, Filter.eq("x", 0)));
            assertFalse(file.mightMatch(0, Filter.isNotNull("x")));
        }
    }

    @Test
    void theNumberOfNullsTellsWhichGroupsHoldSome() throws IOException {
        Consumer<Thrift.Writer> optional = e -> e.i32(6, 6);
        // Of three rows; -1 stands for a file that does not say.
        for (int nulls : new int[] {-1, 0, 1, 3}) {
            Consumer<Thrift.Writer> stats = s -> {
                if (nulls >= 0) {
                    s.i64(3, nulls);
                }
            };
            try (ParquetFile file = open(INT32, -1, true, optional, new byte[0], 3, stats)) {
                assertEquals(nulls != 0, file.mightMatch(0, Filter.isNull("x")), nulls + " nulls");
                assertEquals(nulls != 3, file.mightMatch(0, Filter.isNotNull("x")), nulls + " nulls");
                assertEquals(nulls != 3, file.mightMatch(0, Filter.not(Filter.isNull("x"))), nulls + " nulls");
                assertTrue(file.mightMatch(0, Filter.isNull("absent")), "reading the rows says it is missing");
            }
        }
        try (ParquetFile file = open(INT32, DATE, ints(1, 2), 2, s -> {})) {
            assertFalse(file.mightMatch(0, Filter.isNull("x")), "a required column");
            assertTrue(file.mightMatch(0, Filter.isNotNull("x")));
        }
    }

    /** Writers may cut long texts; a character cut in two is not a text, and would sort after the real one. */
    @Test
    void aBoundCutInsideACharacterExcludesNothing() throws IOException {
        byte[] text = "a東京".getBytes(StandardCharsets.UTF_8);
        byte[] page = ByteBuffer.allocate(4 + text.length)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt(text.length)
                .put(text)
                .array();
        for (int cut : new int[] {1, 2, 3, 4, text.length}) {
            Consumer<Thrift.Writer> stats =
                    s -> s.binary(5, "b".getBytes(StandardCharsets.UTF_8)).binary(6, Arrays.copyOf(text, cut));
            try (ParquetFile file = open(BYTE_ARRAY, e -> e.i32(6, 0), page, 1, stats)) {
                boolean whole = cut == 1 || cut == 4 || cut == text.length;
                assertEquals(!whole, file.mightMatch(0, Filter.lt("x", "a")), "cut to " + cut + " bytes");
                assertEquals(!whole, file.mightMatch(0, Filter.eq("x", "c")), "cut to " + cut + " bytes");
                for (Filter filter : List.of(Filter.eq("x", "a東京"), Filter.lt("x", "a東亰"), Filter.gt("x", "a"))) {
                    assertEquals(List.of("a東京"), values(file, filter), filter + ", cut to " + cut + " bytes");
                }
            }
        }
    }

    @Test
    void malformedAnnotationsFail() throws IOException {
        byte[] page = new byte[8];
        assertMalformed("precision is from 1 to 9", () -> open(INT32, decimal(10, 0), page, 1, s -> {}));
        assertMalformed("precision is from 1 to 18", () -> open(INT64, decimal(19, 0), page, 1, s -> {}));
        assertMalformed("precision is from 1 to 4", () -> open(FIXED, 2, decimal(5, 0), page, 1, s -> {}));
        assertMalformed("precision is from 1 to 1000", () -> open(BYTE_ARRAY, decimal(1001, 0), page, 1, s -> {}));
        assertMalformed("DECIMAL(4, 5)", () -> open(INT32, decimal(4, 5), page, 1, s -> {}));
        assertMalformed("DECIMAL(4, -1)", () -> open(INT32, decimal(4, -1), page, 1, s -> {}));
        assertMalformed("DECIMAL(0, 0)", () -> open(INT32, e -> e.i32(6, 5), page, 1, s -> {}));
        assertMalformed("a DECIMAL of physical type 5", () -> open(5, decimal(4, 2), page, 1, s -> {}));
        assertMalformed("a DATE of physical type 2", () -> open(INT64, DATE, page, 1, s -> {}));
        assertMalformed("array of 0 bytes", () -> open(FIXED, 0, decimal(4, 2), page, 1, s -> {}));
        // An array of no byte, and fewer bytes than the values take.
        try (ParquetFile file = open(BYTE_ARRAY, decimal(4, 2), new byte[4], 1, s -> {})) {
            assertThrows(java.io.UncheckedIOException.class, () -> values(file, null));
        }
        try (ParquetFile file = open(FIXED, 5, decimal(4, 2), page, 2, s -> {})) {
            assertThrows(java.io.UncheckedIOException.class, () -> values(file, null));
        }
        assertMalformed("array of 0 bytes", () -> open(FIXED, 0, e -> {}, page, 1, s -> {}));
        IOException other = assertThrows(IOException.class, () -> open(8, e -> {}, page, 1, s -> {}));
        assertTrue(other.getMessage().contains("physical type 8 is not supported"), other::getMessage);
    }

    /** Their raw bytes and what they are, so that the other columns of the file stay readable. */
    @Test
    void int96AndOtherFixedArraysAreBytes() throws IOException {
        byte[] page = new byte[24];
        for (int i = 0; i < page.length; i++) {
            page[i] = (byte) i;
        }
        Consumer<Thrift.Writer> uuid = e -> e.struct(10).struct(14).end().end();
        // Bounds of an order that is not that of the bytes exclude nothing.
        Consumer<Thrift.Writer> stats = s -> s.binary(1, new byte[12])
                .binary(2, new byte[12])
                .binary(5, new byte[12])
                .binary(6, new byte[12]);
        bytes(open(INT96, e -> {}, page, 2, stats), "INT96", 12, page);
        bytes(open(FIXED, 12, e -> {}, page, 2, stats), "FIXED_LEN_BYTE_ARRAY", 12, page);
        bytes(open(FIXED, 8, uuid, page, 3, stats), "UUID", 8, page);
        try (ParquetFile file = open(INT96, e -> {}, page, 3, s -> {})) {
            assertThrows(
                    java.io.UncheckedIOException.class, () -> values(file, null), "fewer bytes than the values take");
        }
    }

    private static void bytes(ParquetFile file, String annotation, int length, byte[] page) throws IOException {
        try (file) {
            assertEquals(
                    new ParquetSchema.Column("x", ParquetType.BINARY, false),
                    file.schema().columns().getFirst());
            assertEquals(annotation, file.annotation("x").orElseThrow());
            assertTrue(file.mightMatch(0, Filter.eq("x", "a")));
            List<Object> values = values(file, null);
            assertEquals(page.length / length, values.size());
            for (int i = 0; i < values.size(); i++) {
                assertArrayEquals(Arrays.copyOfRange(page, i * length, (i + 1) * length), (byte[]) values.get(i));
            }
        }
    }

    /** Whatever the physical type read, the one written is that of the precision. */
    @Test
    void aCopyKeepsTypeAndValues() throws IOException {
        byte[] arrays = Plain.encode(
                Stored.as(ParquetType.BINARY), List.of(bytes(-1), bytes(128), new byte[] {0, 0, 5}, bytes(-129)));
        copied(open(BYTE_ARRAY, decimal(30, 1), arrays, 4, s -> {}), FIXED);
        copied(open(BYTE_ARRAY, decimal(12, 1), arrays, 4, s -> {}), INT64);
        copied(open(BYTE_ARRAY, decimal(4, 1), arrays, 4, s -> {}), INT32);
        byte[] fixed = {0, 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0x80, 0};
        copied(open(FIXED, 3, decimal(5, 0), fixed, 2, s -> {}), INT32);
        copied(open(INT32, decimal(9, 2), ints(-999_999_999, 1050), 2, s -> {}), INT32);
        byte[] longs = Plain.encode(Stored.as(ParquetType.INT64), List.of(-99_999L, 5L));
        copied(open(INT64, decimal(5, 5), longs, 2, s -> {}), INT32);
        copied(open(INT64, decimal(18, 5), longs, 2, s -> {}), INT64);
        copied(open(INT32, DATE, ints(-1, 0, 1), 3, s -> {}), INT32);
    }

    private void copied(ParquetFile file, int physical) throws IOException {
        Path copy = Files.createTempFile(dir, "copy", ".parquet");
        try (file) {
            try (ParquetWriter writer =
                    new ParquetWriter(Files.newOutputStream(copy), file.schema(), ParquetCodec.SNAPPY, 100)) {
                for (Row row : (Iterable<Row>) () -> file.rows(null)) {
                    writer.write(row);
                }
            }
            try (ParquetFile written = ParquetFile.open(copy)) {
                assertEquals(file.schema(), written.schema());
                assertEquals(values(file, null), values(written, null));
                assertEquals(
                        physical,
                        Stored.written(file.schema().columns().getFirst()).number());
            }
        }
    }

    private static void assertMalformed(String why, org.junit.jupiter.api.function.Executable open) {
        ParquetFormatException e = assertThrows(ParquetFormatException.class, open);
        assertTrue(e.getMessage().contains(why), e::getMessage);
    }

    private static List<Object> values(ParquetFile file, Filter filter) {
        List<Object> values = new ArrayList<>();
        file.rows(filter).forEachRemaining(row -> values.add(row.get("x")));
        return values;
    }

    private static List<BigDecimal> decimals(String... values) {
        return Arrays.stream(values).map(BigDecimal::new).toList();
    }

    private static byte[] ints(Integer... values) {
        return Plain.encode(Stored.as(ParquetType.INT32), Arrays.asList((Object[]) values));
    }

    private static byte[] bytes(int value) {
        return BigInteger.valueOf(value).toByteArray();
    }

    private static Consumer<Thrift.Writer> decimal(int precision, int scale) {
        return e -> e.i32(6, 5).i32(7, scale).i32(8, precision);
    }

    /** @param fields the numbers of the minimum and the maximum */
    private static Consumer<Thrift.Writer> stats(int[] fields, int min, int max) {
        return fields[0] == 2
                ? s -> s.binary(1, ints(max)).binary(2, ints(min))
                : s -> s.binary(5, ints(max)).binary(6, ints(min));
    }

    private ParquetFile open(
            int physical, Consumer<Thrift.Writer> meaning, byte[] page, int rows, Consumer<Thrift.Writer> stats)
            throws IOException {
        return open(physical, -1, meaning, page, rows, stats);
    }

    private ParquetFile open(
            int physical,
            int length,
            Consumer<Thrift.Writer> meaning,
            byte[] page,
            int rows,
            Consumer<Thrift.Writer> stats)
            throws IOException {
        return open(physical, length, false, meaning, page, rows, stats);
    }

    /** A file of one column {@code x} of one plain page. */
    private ParquetFile open(
            int physical,
            int length,
            boolean nullable,
            Consumer<Thrift.Writer> meaning,
            byte[] page,
            int rows,
            Consumer<Thrift.Writer> stats)
            throws IOException {
        byte[] header = new Thrift.Writer()
                .i32(1, Footer.PAGE_DATA)
                .i32(2, page.length)
                .i32(3, page.length)
                .struct(5)
                .i32(1, rows)
                .i32(2, Footer.ENCODING_PLAIN)
                .i32(3, Footer.ENCODING_RLE)
                .i32(4, Footer.ENCODING_RLE)
                .end()
                .end()
                .bytes();
        ByteArrayOutputStream pages = new ByteArrayOutputStream();
        pages.writeBytes(header);
        pages.writeBytes(page);

        Thrift.Writer footer = new Thrift.Writer().i32(1, 1).list(2, Thrift.STRUCT, 2);
        footer.element().string(4, "schema").i32(5, 1).end();
        footer.element().i32(1, physical);
        if (length >= 0) {
            footer.i32(2, length);
        }
        footer.i32(3, nullable ? 1 : 0).string(4, "x");
        meaning.accept(footer);
        footer.end().i64(3, rows).list(4, Thrift.STRUCT, 1);
        footer.element().list(1, Thrift.STRUCT, 1).element().i64(2, 4).struct(3);
        footer.i32(1, physical).list(2, Thrift.I32, 1).i32(Footer.ENCODING_PLAIN);
        footer.list(3, Thrift.BINARY, 1).string("x");
        footer.i32(4, 0)
                .i64(5, rows)
                .i64(6, pages.size())
                .i64(7, pages.size())
                .i64(9, 4)
                .struct(12);
        stats.accept(footer);
        footer.end().end().end(); // statistics, column metadata, column chunk
        footer.i64(2, pages.size()).i64(3, rows).end().end();
        return ParquetFile.open(Files.write(
                Files.createTempFile(dir, "x", ".parquet"),
                ParquetHostileFileTest.bytes(pages.toByteArray(), footer.bytes())));
    }
}
