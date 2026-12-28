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
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The pieces of the Parquet format, and files written and read back. */
class ParquetFormatTest {

    private static final ParquetSchema ALL = ParquetSchema.of(
            ParquetSchema.required("id", ParquetType.INT64),
            ParquetSchema.optional("small", ParquetType.INT32),
            ParquetSchema.optional("ratio", ParquetType.FLOAT),
            ParquetSchema.optional("amount", ParquetType.DOUBLE),
            ParquetSchema.optional("flag", ParquetType.BOOLEAN),
            ParquetSchema.optional("city", ParquetType.STRING),
            ParquetSchema.optional("blob", ParquetType.BINARY),
            ParquetSchema.required("label", ParquetType.STRING));

    private static final String[] CITIES = {"Lyon", "Paris", "Nantes", "Zürich", "Évry"};

    @TempDir
    Path dir;

    @Test
    void thriftCompactStructsRoundTrip() throws IOException {
        Thrift.Writer w = new Thrift.Writer()
                .i32(1, -3)
                .i64(2, Long.MAX_VALUE)
                .bool(3, true)
                .string(20, "far id")
                .list(21, Thrift.I32, 20);
        for (int i = 0; i < 20; i++) {
            w.i32(i - 10);
        }
        w.struct(22)
                .bool(1, false)
                .end()
                .list(23, Thrift.STRUCT, 1)
                .element()
                .i32(1, 7)
                .end();
        byte[] bytes = w.end().bytes();

        Map<Integer, Object> read = new Thrift.Reader(bytes, 0).struct();

        assertEquals(-3L, read.get(1));
        assertEquals(Long.MAX_VALUE, read.get(2));
        assertEquals(true, read.get(3));
        assertEquals("far id", Thrift.string(read, 20));
        assertEquals(20, Thrift.list(read, 21).size());
        assertEquals(-10L, Thrift.list(read, 21).get(0));
        assertEquals(false, Thrift.struct(read, 22).get(1));
        assertEquals(Map.of(1, 7L), Thrift.list(read, 23).get(0));
        // Field 1, i32, zigzag(-3) = 5: one byte of header, one of value.
        assertArrayEquals(new byte[] {0x15, 0x05}, Arrays.copyOf(bytes, 2));
    }

    @Test
    void snappyDecodesAHandWrittenStreamAndRoundTrips() throws IOException {
        // Length 12, a literal "abc", then a copy of 9 bytes from 3 back.
        byte[] stream = {0x0C, 0x08, 'a', 'b', 'c', 0x15, 0x03};
        assertEquals(
                "abcabcabcabc",
                new String(Snappy.decompress(stream, ParquetLimits.MAX_ARRAY), StandardCharsets.US_ASCII));

        Random random = new Random(7);
        for (int size : new int[] {0, 1, 5, 100, 70_000, 300_000}) {
            byte[] data = new byte[size];
            for (int i = 0; i < size; i++) {
                data[i] = (byte) (i % 3 == 0 ? random.nextInt(4) : 'x');
            }
            byte[] compressed = Snappy.compress(data);
            assertArrayEquals(data, Snappy.decompress(compressed, ParquetLimits.MAX_ARRAY), "size " + size);
            if (size >= 100) {
                assertTrue(compressed.length < size, "repetitive data compresses, size " + size);
            }
        }
        byte[] noise = new byte[50_000];
        random.nextBytes(noise);
        assertArrayEquals(noise, Snappy.decompress(Snappy.compress(noise), ParquetLimits.MAX_ARRAY));
        assertThrows(IOException.class, () -> Snappy.decompress(new byte[] {0x0C, 0x08, 'a'}, ParquetLimits.MAX_ARRAY));
    }

    @Test
    void rleHybridMatchesTheSpecificationAndRoundTrips() throws IOException {
        // A run of eight 1s: header 8 << 1, then the value in one byte.
        assertArrayEquals(new byte[] {0x10, 0x01}, Rle.encode(new int[] {1, 1, 1, 1, 1, 1, 1, 1}, 8, 1));
        // 0..7 bit-packed on 3 bits: the example of the Parquet documentation.
        assertArrayEquals(
                new byte[] {0x03, (byte) 0x88, (byte) 0xC6, (byte) 0xFA},
                Rle.encode(new int[] {0, 1, 2, 3, 4, 5, 6, 7}, 8, 3));

        Random random = new Random(11);
        for (int width : new int[] {1, 3, 8, 17, 31}) {
            int[] values = new int[1_000];
            for (int i = 0; i < values.length; i++) {
                values[i] = i % 100 < 40 ? 5 % (1 << width) : random.nextInt(1 << Math.min(width, 30));
            }
            byte[] encoded = Rle.encode(values, values.length, width);
            int[] back = new int[values.length];
            Rle.decode(encoded, 0, encoded.length, width, values.length, back);
            assertArrayEquals(values, back, "width " + width);
        }
    }

    @Test
    void aHandWrittenFileIsReadAndTheWriterLaysOutTheSamePage() throws IOException {
        // One required INT32 column x holding 7 and -1: a v1 page, PLAIN, uncompressed.
        byte[] page = {
            0x15, 0x00, // type: DATA_PAGE
            0x15, 0x10, // uncompressed_page_size: 8
            0x15, 0x10, // compressed_page_size: 8
            0x2C, // data_page_header
            0x15, 0x04, // num_values: 2
            0x15, 0x00, // encoding: PLAIN
            0x15, 0x06, // definition_level_encoding: RLE
            0x15, 0x06, // repetition_level_encoding: RLE
            0x00, 0x00, 7, 0, 0, 0, // 7
            -1, -1, -1, -1 // -1
        };
        byte[] footer = {
            0x15, 0x02, // version: 1
            0x19, 0x2C, // schema: 2 elements
            0x48, 0x01, 's', 0x15, 0x02, 0x00, // root "s", 1 child
            0x15, 0x02, 0x25, 0x00, 0x18, 0x01, 'x', 0x00, // INT32, REQUIRED, "x"
            0x16, 0x04, // num_rows: 2
            0x19, 0x1C, // row_groups: 1
            0x19, 0x1C, // columns: 1
            0x26, 0x08, // file_offset: 4
            0x1C, // meta_data
            0x15, 0x02, // type: INT32
            0x19, 0x25, 0x00, 0x06, // encodings: PLAIN, RLE
            0x19, 0x18, 0x01, 'x', // path_in_schema: ["x"]
            0x15, 0x00, // codec: UNCOMPRESSED
            0x16, 0x04, // num_values: 2
            0x16, 0x32, // total_uncompressed_size: 25
            0x16, 0x32, // total_compressed_size: 25
            0x26, 0x08, // data_page_offset: 4
            0x00, 0x00, 0x16, 0x32, // total_byte_size: 25
            0x16, 0x04, // num_rows: 2
            0x00, 0x00
        };
        ByteArrayOutputStream file = new ByteArrayOutputStream();
        file.writeBytes(ParquetWriter.MAGIC);
        file.writeBytes(page);
        file.writeBytes(footer);
        file.writeBytes(ByteBuffer.allocate(4)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt(footer.length)
                .array());
        file.writeBytes(ParquetWriter.MAGIC);
        Path hand = Files.write(dir.resolve("hand.parquet"), file.toByteArray());

        try (ParquetFile read = ParquetFile.open(hand)) {
            assertEquals(ParquetSchema.of(ParquetSchema.required("x", ParquetType.INT32)), read.schema());
            assertEquals(List.of(row(List.of("x"), 7), row(List.of("x"), -1)), ParquetHostileFileTest.read(read));
            assertTrue(read.mightMatch(0, Filter.gt("x", 5)), "no statistics: may match");
        }

        ByteArrayOutputStream written = new ByteArrayOutputStream();
        try (ParquetWriter writer = new ParquetWriter(
                written,
                ParquetSchema.of(ParquetSchema.required("x", ParquetType.INT32)),
                ParquetCodec.UNCOMPRESSED,
                10)) {
            writer.write(List.of(7));
            writer.write(List.of(-1));
        }
        byte[] bytes = written.toByteArray();
        assertArrayEquals(ParquetWriter.MAGIC, Arrays.copyOf(bytes, 4));
        assertArrayEquals(page, Arrays.copyOfRange(bytes, 4, 4 + page.length), "the same page, byte for byte");
        assertArrayEquals(ParquetWriter.MAGIC, Arrays.copyOfRange(bytes, bytes.length - 4, bytes.length));
    }

    @Test
    void everyTypeNullAndCodecRoundTripsThroughPagesV1AndV2() throws IOException {
        List<Row> rows = rows(2_500);
        for (ParquetCodec codec : ParquetCodec.values()) {
            for (boolean v2 : new boolean[] {false, true}) {
                Path file = dir.resolve(codec + "-" + v2 + ".parquet");
                try (OutputStream out = Files.newOutputStream(file);
                        ParquetWriter writer = new ParquetWriter(out, ALL, codec, 1_000, 300, v2)) {
                    for (Row row : rows) {
                        writer.write(row);
                    }
                }
                try (ParquetFile read = ParquetFile.open(file)) {
                    assertEquals(3, read.rowGroups());
                    assertEquals(2_500, read.rows());
                    List<Row> back = new ArrayList<>();
                    read.rows(null).forEachRemaining(back::add);
                    assertRowsEqual(rows, back, codec + (v2 ? " v2" : " v1"));
                }
            }
        }
    }

    @Test
    void aNaNBoundMustNotHideFiniteValues() throws IOException {
        byte[] source;
        try (var in = getClass().getResourceAsStream("/float-stats.parquet")) {
            source = in.readAllBytes();
        }
        int end = source.length - 8;
        int length = ByteBuffer.wrap(source).order(ByteOrder.LITTLE_ENDIAN).getInt(end);
        byte[] pages = Arrays.copyOfRange(source, 4, end - length);
        for (boolean lower : new boolean[] {true, false}) {
            // Change only one bound of group 0. Both columns still hold [1, NaN, 1].
            Footer.Meta meta = Footer.read(Arrays.copyOfRange(source, end - length, end));
            var chunks = meta.rowGroups().getFirst().chunks();
            var f = chunks.get(0);
            var d = chunks.get(1);
            ByteBuffer.wrap(lower ? f.min() : f.max())
                    .order(ByteOrder.LITTLE_ENDIAN)
                    .putFloat(Float.NaN);
            ByteBuffer.wrap(lower ? d.min() : d.max())
                    .order(ByteOrder.LITTLE_ENDIAN)
                    .putDouble(Double.NaN);
            Path file = Files.write(
                    dir.resolve("nan-bound.parquet"), ParquetHostileFileTest.bytes(pages, Footer.write(meta, "test")));
            try (var read = ParquetFile.open(file)) {
                List<Row> all = new ArrayList<>();
                read.rows(null).forEachRemaining(all::add);
                assertEquals(6, all.size());
                for (String column : List.of("f", "d")) {
                    for (Filter filter : List.of(Filter.eq(column, 1.0), Filter.lt(column, 2.0))) {
                        List<Row> actual = new ArrayList<>();
                        read.rows(filter).forEachRemaining(actual::add);
                        List<Row> expected = all.stream().filter(filter::test).toList();
                        assertEquals(5, expected.size());
                        assertEquals(expected, actual, filter.toString());
                    }
                    assertTrue(read.mightMatch(0, Filter.eq(column, 2.0)), "invalid bound");
                    assertFalse(read.mightMatch(1, Filter.eq(column, 2.0)), "valid bounds");
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"uint-stats.parquet", "uint-converted.parquet", "uint-logical.parquet"})
    void unsignedBoundsAcrossTheSignBitMustNotHidePhysicalValues(String name) throws IOException {
        // PyArrow 27, PLAIN UINT_32 and UINT_64. The last two fixtures keep only the converted
        // or logical annotation in the same footer. Group 0 crosses the sign bit, groups 1
        // and 2 stay below and above it respectively. Legio reads the signed physical values.
        Path file = dir.resolve(name);
        try (var in = getClass().getResourceAsStream("/" + name)) {
            Files.copy(in, file);
        }
        try (ParquetFile read = ParquetFile.open(file)) {
            List<Row> all = new ArrayList<>();
            read.rows(null).forEachRemaining(all::add);
            assertEquals(9, all.size());
            assertEquals(Integer.MIN_VALUE, all.get(1).get("u32"));
            assertEquals(Long.MIN_VALUE, all.get(1).get("u64"));
            for (String column : List.of("u32", "u64")) {
                assertTrue(read.mightMatch(0, Filter.eq(column, 0)));
                assertFalse(read.mightMatch(1, Filter.lt(column, 0)));
                assertFalse(read.mightMatch(2, Filter.ge(column, 0)));
                for (Filter.Op op : Filter.Op.values()) {
                    for (long value : new long[] {
                        Long.MIN_VALUE, Integer.MIN_VALUE, -1, 0, 1, 2, Integer.MAX_VALUE, Long.MAX_VALUE
                    }) {
                        Filter filter = new Filter.Compare(column, op, value);
                        List<Row> actual = new ArrayList<>();
                        read.rows(filter).forEachRemaining(actual::add);
                        assertEquals(all.stream().filter(filter::test).toList(), actual, filter.toString());
                    }
                }
            }
        }
    }

    @Test
    void floatingStatisticsCanOmitNaNs() throws IOException {
        // PyArrow 27, PLAIN, groups of three: [1, NaN, 1] then [1, 1, 1] for both FLOAT and DOUBLE.
        // Both groups report min = max = 1, so only a row-level check can distinguish them.
        Path file = dir.resolve("float-stats.parquet");
        try (var in = getClass().getResourceAsStream("/float-stats.parquet")) {
            Files.copy(in, file);
        }
        try (ParquetFile read = ParquetFile.open(file)) {
            List<Row> all = new ArrayList<>();
            read.rows(null).forEachRemaining(all::add);
            assertEquals(6, all.size());
            for (String column : List.of("f", "d")) {
                assertTrue(Double.isNaN(((Number) all.get(1).get(column)).doubleValue()));
                assertFalse(read.mightMatch(0, Filter.eq(column, 2.0)), "safe pruning remains enabled");
                for (Filter.Op op : Filter.Op.values()) {
                    for (double value : new double[] {0, 1, 2, Double.POSITIVE_INFINITY, Double.NaN}) {
                        Filter filter = new Filter.Compare(column, op, value);
                        List<Row> actual = new ArrayList<>();
                        read.rows(filter).forEachRemaining(actual::add);
                        assertEquals(all.stream().filter(filter::test).toList(), actual, filter.toString());
                    }
                }
            }
        }
    }

    @Test
    void rowGroupStatisticsSkipOnlyGroupsWithoutMatches() throws IOException {
        Path file = dir.resolve("sorted.parquet");
        List<Row> rows = rows(10_000);
        try (OutputStream out = Files.newOutputStream(file);
                ParquetWriter writer = new ParquetWriter(out, ALL, ParquetCodec.SNAPPY, 1_000)) {
            for (Row row : rows) {
                writer.write(row);
            }
        }
        try (ParquetFile read = ParquetFile.open(file)) {
            assertEquals(10, read.rowGroups());
            assertEquals(2, groups(read, Filter.gt("id", 8_500)));
            assertEquals(1, groups(read, Filter.eq("id", 4_321)));
            assertEquals(1, groups(read, Filter.not(Filter.lt("id", 9_000L))));
            assertEquals(2, groups(read, Filter.or(Filter.lt("id", 10), Filter.ge("id", 9_999))));
            assertEquals(0, groups(read, Filter.and(Filter.lt("id", 1_000), Filter.gt("id", 2_000))));
            assertEquals(0, groups(read, Filter.eq("label", "nowhere")), "labels run from l00000 to l09999");
            assertEquals(10, groups(read, Filter.eq("city", "Lyon")));
            assertEquals(10, groups(read, Filter.not(Filter.eq("city", "Lyon"))));
            assertEquals(10, groups(read, Filter.isNull("city")));
            assertEquals(10, groups(read, Filter.isNotNull("city")));
            assertEquals(0, groups(read, Filter.isNull("label")), "a column without nulls");
            assertEquals(1, groups(read, Filter.and(Filter.ge("label", "l0432"), Filter.lt("label", "l0433"))));

            Random random = new Random(3);
            String[] columns = {"id", "small", "amount", "city", "label", "flag"};
            for (int i = 0; i < 300; i++) {
                Filter filter = randomFilter(random, columns, 2);
                long expected = rows.stream().filter(filter::test).count();
                long actual = 0;
                for (Iterator<Row> it = read.rows(filter); it.hasNext(); it.next()) {
                    actual++;
                }
                assertEquals(expected, actual, "pruning never loses a row: " + filter);
            }
        }
    }

    @Test
    void anUnsupportedFileFailsWithTheReason() throws IOException {
        Path notParquet = Files.writeString(dir.resolve("text.parquet"), "hello, this is not parquet at all");
        IOException e = assertThrows(IOException.class, () -> ParquetFile.open(notParquet));
        assertTrue(e.getMessage().contains("not a Parquet file"), e.getMessage());

        assertThrows(
                IllegalArgumentException.class,
                () -> new ParquetWriter(new ByteArrayOutputStream(), ALL, ParquetCodec.GZIP, 10)
                        .write(Row.of(List.of("id", "small"), 1L, "not a number")));
    }

    // --- helpers ------------------------------------------------------------------------------

    private static List<Row> rows(int count) {
        List<Row> rows = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            rows.add(row(
                    ALL.names(),
                    (long) i,
                    i % 7 == 0 ? null : i - 1_000,
                    i % 11 == 0 ? null : i / 4f,
                    i % 13 == 0 ? null : i * 1.5 - 300,
                    i % 5 == 0 ? null : i % 3 == 0,
                    i % 4 == 0 ? null : CITIES[i % CITIES.length],
                    i % 9 == 0 ? null : new byte[] {(byte) i, (byte) (i >> 8)},
                    String.format("l%05d", i)));
        }
        return rows;
    }

    private static Row row(List<String> columns, Object... values) {
        return new Row(columns, Arrays.asList(values));
    }

    private static int groups(ParquetFile file, Filter filter) {
        int n = 0;
        for (int g = 0; g < file.rowGroups(); g++) {
            if (file.mightMatch(g, filter)) {
                n++;
            }
        }
        return n;
    }

    private static Filter randomFilter(Random random, String[] columns, int depth) {
        int kind = depth == 0 ? 0 : random.nextInt(4);
        if (depth == 0 && random.nextInt(8) == 0) {
            return new Filter.IsNull(columns[random.nextInt(columns.length)], random.nextBoolean());
        }
        return switch (kind) {
            case 1 -> Filter.and(randomFilter(random, columns, depth - 1), randomFilter(random, columns, depth - 1));
            case 2 -> Filter.or(randomFilter(random, columns, depth - 1), randomFilter(random, columns, depth - 1));
            case 3 -> Filter.not(randomFilter(random, columns, depth - 1));
            default -> {
                String column = columns[random.nextInt(columns.length)];
                Object value = switch (column) {
                    case "id" -> (long) random.nextInt(11_000) - 500;
                    case "small" -> random.nextInt(11_000) - 1_500;
                    case "amount" -> random.nextDouble() * 16_000 - 500;
                    case "city" -> CITIES[random.nextInt(CITIES.length)];
                    case "label" -> String.format("l%05d", random.nextInt(11_000));
                    default -> random.nextBoolean();
                };
                Filter.Op op = Filter.Op.values()[random.nextInt(Filter.Op.values().length)];
                yield new Filter.Compare(column, op, value);
            }
        };
    }

    /** Each column is an INT64 named after what its footer says it means. */
    @Test
    void theLogicalTypesReadingIgnoresAreKnown() throws IOException {
        Map<String, Consumer<Thrift.Writer>> columns = new LinkedHashMap<>();
        columns.put("plain", c -> {});
        columns.put("signed", c -> c.i32(6, 18));
        columns.put(
                "signed, logical",
                c -> c.struct(10).struct(10).bool(2, true).end().end());
        columns.put("TIME", c -> c.i32(6, 8));
        columns.put("TIME, logical", c -> c.struct(10).struct(7).end().end());
        columns.put("TIMESTAMP", c -> c.i32(6, 10));
        columns.put("TIMESTAMP, logical", c -> c.struct(10).struct(8).end().end());
        columns.put("an unsigned integer", c -> c.i32(6, 14));
        columns.put(
                "an unsigned integer, logical",
                c -> c.struct(10).struct(10).bool(2, false).end().end());
        columns.put("logical type 99", c -> c.struct(10).struct(99).end().end());
        columns.put("converted type 21", c -> c.i32(6, 21));

        Thrift.Writer footer = new Thrift.Writer().i32(1, 1).list(2, Thrift.STRUCT, columns.size() + 1);
        footer.element().string(4, "schema").i32(5, columns.size()).end();
        columns.forEach((name, meaning) -> {
            footer.element().i32(1, 2).i32(3, 0).string(4, name);
            meaning.accept(footer);
            footer.end();
        });
        footer.i64(3, 0).list(4, Thrift.STRUCT, 0).end();
        Path path =
                Files.write(dir.resolve("meanings.parquet"), ParquetHostileFileTest.bytes(new byte[0], footer.bytes()));

        try (ParquetFile file = ParquetFile.open(path)) {
            for (String name : columns.keySet()) {
                String expected = name.startsWith("plain") || name.startsWith("signed") ? null : name.split(",")[0];
                assertEquals(Optional.ofNullable(expected), file.annotation(name), name);
            }
            assertThrows(IllegalArgumentException.class, () -> file.annotation("missing"));
        }
    }

    private static void assertRowsEqual(List<Row> expected, List<Row> actual, String what) {
        assertEquals(expected.size(), actual.size(), what);
        for (int i = 0; i < expected.size(); i++) {
            Row e = expected.get(i);
            Row a = actual.get(i);
            assertEquals(e.columns(), a.columns(), what);
            for (int c = 0; c < e.size(); c++) {
                Object x = e.get(c);
                Object y = a.get(c);
                if (x instanceof byte[] bx) {
                    assertArrayEquals(bx, (byte[]) y, what + " row " + i);
                } else {
                    assertEquals(
                            x, y, what + " row " + i + " column " + e.columns().get(c));
                }
            }
        }
        assertFalse(expected.isEmpty());
    }
}
