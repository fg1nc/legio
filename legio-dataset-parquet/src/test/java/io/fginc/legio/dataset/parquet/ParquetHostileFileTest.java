package io.fginc.legio.dataset.parquet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.Row;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Small malformed files: each declares more than it holds, or nests without end. Reading one fails
 * with a {@link ParquetFormatException}, before the declared sizes are allocated.
 */
class ParquetHostileFileTest {

    private static final ParquetSchema ONE_INT = ParquetSchema.of(ParquetSchema.required("x", ParquetType.INT32));

    /** Limits that let every declared size through, so that the other checks are what refuses. */
    private static final ParquetLimits NONE = new ParquetLimits(Long.MAX_VALUE, ParquetLimits.MAX_ARRAY);

    @TempDir
    Path dir;

    @Test
    void aFooterThatAnnouncesTwoBillionRowsFailsWithoutAllocatingThem() throws IOException {
        Path file = lyingRowCount(Integer.MAX_VALUE);
        assertTrue(Files.size(file) < 200, "a small file: " + Files.size(file) + " bytes");

        // Within limits or without, rows are decoded as the pages hold them: 3, not 2^31 - 1.
        for (ParquetLimits limits : List.of(ParquetLimits.DEFAULT, NONE)) {
            try (ParquetFile parquet = ParquetFile.open(file, limits)) {
                ParquetFormatException e = assertThrows(ParquetFormatException.class, () -> read(parquet));
                assertTrue(e.getMessage().contains("pages end after 3 of 2147483647 values"), e.getMessage());
            }
        }
    }

    @Test
    void rowsWithoutAnyColumnAreCountedInTheFile() throws Exception {
        for (int announced : new int[] {3, Integer.MAX_VALUE}) {
            ParquetSource source =
                    ParquetSource.of(lyingRowCount(announced).toString()).columns(new String[0]);
            Iterator<Row> rows = source.read(source.splits().getFirst(), null, task());
            for (int i = 0; i < 3; i++) {
                assertEquals(0, rows.next().size());
            }
            if (announced == 3) {
                assertFalse(rows.hasNext());
            } else {
                assertThrows(UncheckedIOException.class, rows::hasNext);
                ((AutoCloseable) rows).close();
            }
        }
    }

    @Test
    void theSameFileWithItsTrueRowCountReads() throws IOException {
        try (ParquetFile parquet = ParquetFile.open(lyingRowCount(3))) {
            assertEquals(
                    List.of(7, 8, 9),
                    read(parquet).stream().map(r -> r.get("x")).toList());
        }
    }

    @Test
    void aSnappyPageThatAnnouncesTwoGigabytesFails() throws IOException {
        // A varint of 2^31 - 17, then one literal byte.
        byte[] body = {(byte) 0xEF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x07, 0x00, 'x'};
        ParquetFormatException e =
                assertThrows(ParquetFormatException.class, () -> Snappy.decompress(body, ParquetLimits.MAX_ARRAY));
        assertTrue(e.getMessage().contains("Snappy length"), e.getMessage());

        Path file = snappyFile(body, 0x7FFF_FFEF);
        try (ParquetFile parquet = ParquetFile.open(file)) {
            e = assertThrows(ParquetFormatException.class, () -> read(parquet));
            assertTrue(e.getMessage().contains("over the limit"), e.getMessage());
        }
        try (ParquetFile parquet = ParquetFile.open(file, NONE)) {
            e = assertThrows(ParquetFormatException.class, () -> read(parquet));
            assertTrue(e.getMessage().contains("Snappy length"), e.getMessage());
        }
    }

    @Test
    void truncatedSnappyAndGzipFail() {
        // Copy elements whose offsets are cut off, a long literal whose length is cut off.
        for (byte[] cut : new byte[][] {{0x04, 0x01}, {0x04, 0x02, 0x01}, {0x04, 0x03}, {0x04, (byte) 0xF0}}) {
            assertThrows(ParquetFormatException.class, () -> Snappy.decompress(cut, 100), Arrays.toString(cut));
        }
        byte[] gzip = ParquetCodec.GZIP.compress(new byte[1000]);
        assertThrows(ParquetFormatException.class, () -> ParquetCodec.GZIP.decompress(gzip, 1 << 30));
        assertThrows(ParquetFormatException.class, () -> ParquetCodec.GZIP.decompress(gzip, 999));
        assertThrows(
                ParquetFormatException.class,
                () -> ParquetCodec.GZIP.decompress(Arrays.copyOf(gzip, gzip.length / 2), 1000));
    }

    @Test
    void aDeepFooterFailsWithoutOverflowingTheStack() throws IOException {
        // Field 1, a struct, holding field 1, a struct... 200 000 levels deep.
        byte[] deep = new byte[200_000];
        Arrays.fill(deep, (byte) 0x1C);
        ParquetFormatException e =
                assertThrows(ParquetFormatException.class, () -> new Thrift.Reader(deep, 0).struct());
        assertTrue(e.getMessage().contains("nested more than"), e.getMessage());

        Path file = withFooter(deep);
        e = assertThrows(ParquetFormatException.class, () -> ParquetFile.open(file));
        assertTrue(e.getMessage().contains("nested more than"), e.getMessage());
        // A second open fails the same way: nothing was left half done.
        assertThrows(ParquetFormatException.class, () -> ParquetFile.open(file));
    }

    @Test
    void collectionsLargerThanTheirBytesFail() {
        // Field 1, a map of 2^31 - 1 entries of booleans: 7 bytes.
        byte[] map = {0x1B, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x07, 0x11};
        // Refused at once, not after reading two billion booleans of no byte each.
        assertTimeout(
                Duration.ofSeconds(5),
                () -> assertThrows(ParquetFormatException.class, () -> new Thrift.Reader(map, 0).struct()));
        // Field 1, a list of 2^31 - 1 i32s.
        byte[] list = {0x19, (byte) 0xF5, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x07};
        assertThrows(ParquetFormatException.class, () -> new Thrift.Reader(list, 0).struct());
        // Field 1, a binary of 2^32 + 1 bytes: no wrap to 1.
        byte[] binary = {0x18, (byte) 0x81, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x10, 'a', 0x00};
        assertThrows(ParquetFormatException.class, () -> new Thrift.Reader(binary, 0).struct());
    }

    @Test
    void fieldsOfTheWrongTypeFailAsMalformed() throws IOException {
        // A footer whose row groups are integers, not structs.
        byte[] footer = new Thrift.Writer()
                .i32(1, 1)
                .list(2, Thrift.STRUCT, 2)
                .element()
                .string(4, "s")
                .i32(5, 1)
                .end()
                .element()
                .i32(1, 1)
                .i32(3, 0)
                .string(4, "x")
                .end()
                .i64(3, 1)
                .list(4, Thrift.I32, 1)
                .i32(5)
                .end()
                .bytes();
        ParquetFormatException e =
                assertThrows(ParquetFormatException.class, () -> ParquetFile.open(withFooter(footer)));
        assertTrue(e.getMessage().contains("not a struct"), e.getMessage());
    }

    @Test
    void aChunkOutsideTheFileFailsWhenOpened() throws IOException {
        Footer.Meta meta = meta(3, chunk(0, 4, 1L << 40));
        ParquetFormatException e = assertThrows(
                ParquetFormatException.class, () -> ParquetFile.open(withFooter(Footer.write(meta, "test"))));
        assertTrue(e.getMessage().contains("outside"), e.getMessage());
    }

    @Test
    void aSourceReadingAHostileFileFailsItsTask() throws IOException {
        Path file = lyingRowCount(Integer.MAX_VALUE);
        ParquetSource source = ParquetSource.of(file.toString());
        ParquetSource.Part part = source.splits().getFirst();
        var rows = source.read(part, null, task());
        // Its three rows, then the failure.
        Exception e = assertThrows(Exception.class, () -> rows.forEachRemaining(row -> {}));
        assertTrue(e.getCause() instanceof ParquetFormatException, String.valueOf(e));
    }

    /** The rows of row group 0; a reading error as the {@link IOException} it wraps. */
    @Test
    void manyColumnsOfPagesEachWithinTheLimitFailTogether() throws IOException {
        // 200 columns, each one page of 10 000 nulls: every page is within a limit of 10 000 values,
        // but reading a row holds 2 000 000 decoded at once.
        Path file = wideNulls(200, 10_000, false);
        assertTrue(Files.size(file) < 20_000, "a small file: " + Files.size(file) + " bytes");
        try (ParquetFile parquet = ParquetFile.open(file, new ParquetLimits(10_000, ParquetLimits.MAX_ARRAY))) {
            UncheckedIOException e = assertThrows(
                    UncheckedIOException.class, () -> parquet.rows(null).hasNext());
            assertTrue(e.getCause() instanceof ParquetFormatException, e::toString);
            assertTrue(e.getMessage().contains("over the limit of 10000"), e.getMessage());
        }
        try (ParquetFile parquet = ParquetFile.open(file, new ParquetLimits(2_000_000, ParquetLimits.MAX_ARRAY))) {
            assertEquals(10_000, read(parquet).size(), "within a budget for every column together");
        }
    }

    @Test
    void columnsSharingTheSameBytesFailWhenOpened() throws IOException {
        Path file = wideNulls(200, 10, true);
        ParquetFormatException e = assertThrows(ParquetFormatException.class, () -> ParquetFile.open(file, NONE));
        assertTrue(e.getMessage().contains("two column chunks share the bytes"), e.getMessage());
    }

    /**
     * A file of {@code columns} optional INT32 columns, each one page of {@code rows} nulls: a page of
     * its own per column, or one page that every column's chunk points to when {@code shared}.
     */
    private Path wideNulls(int columns, int rows, boolean shared) throws IOException {
        ByteArrayOutputStream run = new ByteArrayOutputStream();
        long header = (long) rows << 1;
        while ((header & ~0x7FL) != 0) {
            run.write((int) (header & 0x7F) | 0x80);
            header >>>= 7;
        }
        run.write((int) header);
        run.write(0);
        byte[] levels = run.toByteArray();
        byte[] body = ByteBuffer.allocate(4 + levels.length)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt(levels.length)
                .put(levels)
                .array();
        byte[] pageHeader = new Thrift.Writer()
                .i32(1, Footer.PAGE_DATA)
                .i32(2, body.length)
                .i32(3, body.length)
                .struct(5)
                .i32(1, rows)
                .i32(2, Footer.ENCODING_PLAIN)
                .i32(3, Footer.ENCODING_RLE)
                .i32(4, Footer.ENCODING_RLE)
                .end()
                .end()
                .bytes();
        ByteArrayOutputStream pages = new ByteArrayOutputStream();
        List<ParquetSchema.Column> schema = new ArrayList<>();
        List<Footer.Chunk> chunks = new ArrayList<>();
        int length = pageHeader.length + body.length;
        for (int c = 0; c < columns; c++) {
            long offset = ParquetWriter.MAGIC.length + (shared ? 0 : (long) c * length);
            if (c == 0 || !shared) {
                pages.write(pageHeader);
                pages.write(body);
            }
            schema.add(new ParquetSchema.Column("c" + c, ParquetType.INT32, true));
            chunks.add(new Footer.Chunk(0, rows, offset, -1, length, length, List.of(0, 3), null, null, -1));
        }
        byte[] footer = Footer.write(
                new Footer.Meta(new ParquetSchema(schema), rows, List.of(new Footer.RowGroup(rows, chunks))), "test");
        return Files.write(dir.resolve(shared ? "shared.parquet" : "wide.parquet"), bytes(pages.toByteArray(), footer));
    }

    static List<Row> read(ParquetFile parquet) throws IOException {
        List<Row> rows = new ArrayList<>();
        try {
            parquet.rows(0, null, null).forEachRemaining(rows::add);
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
        return rows;
    }

    // --- files ---------------------------------------------------------------------------------

    /** A valid file of one INT32 column holding 7, 8, 9, whose row group announces {@code rows}. */
    private Path lyingRowCount(long rows) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ParquetWriter writer = new ParquetWriter(out, ONE_INT, ParquetCodec.UNCOMPRESSED, 10)) {
            for (int v = 7; v <= 9; v++) {
                writer.write(List.of(v));
            }
        }
        return Files.write(Files.createTempFile(dir, "hostile", ".parquet"), withRowCount(out.toByteArray(), rows));
    }

    /** {@code valid}, a file of one row group, with a footer that announces {@code rows} rows. */
    static byte[] withRowCount(byte[] valid, long rows) throws IOException {
        int length = ByteBuffer.wrap(valid, valid.length - 8, 4)
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt();
        Footer.Meta meta = Footer.read(Arrays.copyOfRange(valid, valid.length - 8 - length, valid.length - 8));
        Footer.RowGroup group = meta.rowGroups().getFirst();
        Footer.Meta lying = new Footer.Meta(meta.schema(), rows, List.of(new Footer.RowGroup(rows, group.chunks())));
        return bytes(Arrays.copyOfRange(valid, 4, valid.length - 8 - length), Footer.write(lying, "test"));
    }

    /** One INT32 column, one Snappy data page of 2 values whose body is {@code body}, declaring {@code size}. */
    private Path snappyFile(byte[] body, int size) throws IOException {
        byte[] header = new Thrift.Writer()
                .i32(1, Footer.PAGE_DATA)
                .i32(2, size)
                .i32(3, body.length)
                .struct(5)
                .i32(1, 2)
                .i32(2, Footer.ENCODING_PLAIN)
                .i32(3, Footer.ENCODING_RLE)
                .i32(4, Footer.ENCODING_RLE)
                .end()
                .end()
                .bytes();
        byte[] page = new byte[header.length + body.length];
        System.arraycopy(header, 0, page, 0, header.length);
        System.arraycopy(body, 0, page, header.length, body.length);
        Footer.Meta meta = meta(2, chunk(ParquetCodec.SNAPPY.id, 4, page.length));
        return file(page, Footer.write(meta, "test"));
    }

    private static Footer.Chunk chunk(int codec, long offset, long size) {
        return new Footer.Chunk(codec, 2, offset, -1, size, size, List.of(Footer.ENCODING_PLAIN), null, null, -1);
    }

    private static Footer.Meta meta(long rows, Footer.Chunk chunk) {
        return new Footer.Meta(ONE_INT, rows, List.of(new Footer.RowGroup(rows, List.of(chunk))));
    }

    private Path withFooter(byte[] footer) throws IOException {
        return file(new byte[0], footer);
    }

    private Path file(byte[] pages, byte[] footer) throws IOException {
        return Files.write(Files.createTempFile(dir, "hostile", ".parquet"), bytes(pages, footer));
    }

    static byte[] bytes(byte[] pages, byte[] footer) {
        ByteArrayOutputStream file = new ByteArrayOutputStream();
        file.writeBytes(ParquetWriter.MAGIC);
        file.writeBytes(pages);
        file.writeBytes(footer);
        file.writeBytes(ByteBuffer.allocate(4)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt(footer.length)
                .array());
        file.writeBytes(ParquetWriter.MAGIC);
        return file.toByteArray();
    }

    private static TaskContext task() {
        return (TaskContext) Proxy.newProxyInstance(
                TaskContext.class.getClassLoader(), new Class<?>[] {TaskContext.class}, (p, m, a) -> null);
    }
}
