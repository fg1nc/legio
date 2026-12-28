package io.fginc.legio.dataset.parquet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A file is read a page at a time, and only the columns asked for (or filtered on) are read. */
class ParquetPagesTest {

    private static final ParquetSchema SCHEMA = ParquetSchema.of(
            ParquetSchema.required("id", ParquetType.INT64),
            ParquetSchema.optional("city", ParquetType.STRING),
            ParquetSchema.optional("amount", ParquetType.DOUBLE));

    @TempDir
    Path dir;

    @Test
    void rowsComeOutBeforeTheLaterPagesOfTheirRowGroupAreRead() throws IOException {
        // One row group of 300 rows in pages of 100, whose chunk is cut short of its last byte: the
        // third page is broken, the first two are whole.
        byte[] valid = file(300, 100);
        Path cut = Files.write(
                dir.resolve("cut.parquet"),
                withChunks(
                        valid,
                        c -> new Footer.Chunk(
                                c.codec(),
                                c.values(),
                                c.dataOffset(),
                                c.dictionaryOffset(),
                                c.compressedSize() - 1,
                                c.uncompressedSize(),
                                c.encodings(),
                                c.min(),
                                c.max(),
                                c.nullCount())));

        try (ParquetFile parquet = ParquetFile.open(cut)) {
            Iterator<Row> rows = parquet.rows(List.of("id"), null);
            for (long id = 0; id < 200; id++) {
                assertTrue(rows.hasNext());
                assertEquals(id, rows.next().get("id"));
            }
            UncheckedIOException e = assertThrows(UncheckedIOException.class, rows::hasNext);
            assertTrue(e.getCause() instanceof ParquetFormatException, String.valueOf(e.getCause()));
            assertTrue(e.getMessage().contains("row group 0, column id: a page past the end"), e.getMessage());
        }
    }

    @Test
    void onlyTheColumnsAskedForOrFilteredOnAreRead() throws IOException {
        byte[] valid = file(1_000, 100);
        Path file = Files.write(dir.resolve("whole.parquet"), valid);
        List<Row> all = new ArrayList<>();
        try (ParquetFile parquet = ParquetFile.open(file)) {
            parquet.rows(null).forEachRemaining(all::add);
        }
        assertEquals(1_000, all.size());

        // The same file, whose city column holds garbage.
        byte[] broken = valid.clone();
        Footer.Chunk city = footer(valid).rowGroups().getFirst().chunks().get(1);
        Arrays.fill(broken, (int) city.start(), (int) (city.start() + city.compressedSize()), (byte) 0xFF);
        Path garbage = Files.write(dir.resolve("garbage.parquet"), broken);

        try (ParquetFile parquet = ParquetFile.open(garbage)) {
            Filter filter = Filter.lt("amount", 50.0);
            List<Row> expected = all.stream()
                    .filter(filter::test)
                    .map(r -> Row.of(List.of("id"), r.get("id")))
                    .toList();
            assertEquals(expected, list(parquet.rows(List.of("ID"), filter)), "a filtered column, then dropped");
            assertEquals(
                    all.stream()
                            .map(r -> Row.of(List.of("amount", "id"), r.get("amount"), r.get("id")))
                            .toList(),
                    list(parquet.rows(List.of("amount", "id"), null)),
                    "in the order asked");
            assertEquals(1_000, list(parquet.rows(List.of(), null)).size(), "no column: the rows still count");

            assertThrows(UncheckedIOException.class, () -> list(parquet.rows(null)), "every column");
            assertThrows(
                    UncheckedIOException.class,
                    () -> list(parquet.rows(List.of("id"), Filter.eq("city", "c1"))),
                    "a filter on the broken column");
            assertThrows(IllegalArgumentException.class, () -> parquet.rows(List.of("nowhere"), null));
            assertThrows(IllegalArgumentException.class, () -> parquet.rows(0, List.of("id", "Id"), null));
        }
    }

    @Test
    void pagesHoldingMoreValuesTogetherThanTheLimitFail() throws IOException {
        // Three columns of pages of 100 values and a dictionary of 3: a row holds 303 values.
        Path file = Files.write(dir.resolve("pages.parquet"), file(300, 100));
        try (ParquetFile parquet = ParquetFile.open(file, new ParquetLimits(303, ParquetLimits.MAX_ARRAY))) {
            assertEquals(300, list(parquet.rows(null)).size());
        }
        try (ParquetFile parquet = ParquetFile.open(file, new ParquetLimits(302, ParquetLimits.MAX_ARRAY))) {
            UncheckedIOException e = assertThrows(UncheckedIOException.class, () -> list(parquet.rows(null)));
            assertTrue(
                    e.getMessage().contains("a page of 100 values, which would hold 303 values decoded at once"),
                    e.getMessage());
        }
    }

    @Test
    void aPageHeaderLongerThanTheFirstBytesReadIsReadWhole() throws IOException {
        byte[] values = ByteBuffer.allocate(8)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt(7)
                .putInt(-1)
                .array();
        for (int extra : new int[] {0, 200, 5_000, 100_000}) {
            // A field this reader does not know, of {@code extra} bytes, in the header.
            byte[] header = new Thrift.Writer()
                    .i32(1, Footer.PAGE_DATA)
                    .i32(2, values.length)
                    .i32(3, values.length)
                    .struct(5)
                    .i32(1, 2)
                    .i32(2, Footer.ENCODING_PLAIN)
                    .i32(3, Footer.ENCODING_RLE)
                    .i32(4, Footer.ENCODING_RLE)
                    .end()
                    .binary(9, new byte[extra])
                    .end()
                    .bytes();
            ByteArrayOutputStream page = new ByteArrayOutputStream();
            page.writeBytes(header);
            page.writeBytes(values);
            Footer.Chunk chunk = new Footer.Chunk(
                    ParquetCodec.UNCOMPRESSED.id, 2, 4, -1, page.size(), page.size(), List.of(0), null, null, -1);
            ParquetSchema schema = ParquetSchema.of(ParquetSchema.required("x", ParquetType.INT32));
            Footer.Meta meta = new Footer.Meta(schema, 2, List.of(new Footer.RowGroup(2, List.of(chunk))));
            Path file = Files.write(
                    dir.resolve("header-" + extra + ".parquet"),
                    ParquetHostileFileTest.bytes(page.toByteArray(), Footer.write(meta, "test")));
            try (ParquetFile parquet = ParquetFile.open(file)) {
                assertEquals(
                        List.of(7, -1),
                        list(parquet.rows(null)).stream().map(r -> r.get("x")).toList(),
                        extra + " bytes more");
            }
        }
    }

    // --- files ---------------------------------------------------------------------------------

    /** A file of one row group of {@code rows} rows, in pages of {@code pageRows}, uncompressed. */
    private static byte[] file(int rows, int pageRows) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ParquetWriter writer = new ParquetWriter(out, SCHEMA, ParquetCodec.UNCOMPRESSED, rows, pageRows, false)) {
            for (long id = 0; id < rows; id++) {
                writer.write(Arrays.asList(id, id % 7 == 0 ? null : "c" + id % 3, id % 5 == 0 ? null : id * 0.5));
            }
        }
        return out.toByteArray();
    }

    private static Footer.Meta footer(byte[] file) throws IOException {
        int length = ByteBuffer.wrap(file, file.length - 8, 4)
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt();
        return Footer.read(Arrays.copyOfRange(file, file.length - 8 - length, file.length - 8));
    }

    /** {@code file}, a file of one row group, with its chunks as {@code change} makes them. */
    private static byte[] withChunks(byte[] file, java.util.function.UnaryOperator<Footer.Chunk> change)
            throws IOException {
        int length = ByteBuffer.wrap(file, file.length - 8, 4)
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt();
        Footer.Meta meta = footer(file);
        Footer.RowGroup group = meta.rowGroups().getFirst();
        Footer.Meta changed = new Footer.Meta(
                meta.schema(),
                meta.rows(),
                List.of(new Footer.RowGroup(
                        group.rows(), group.chunks().stream().map(change).toList())));
        return ParquetHostileFileTest.bytes(
                Arrays.copyOfRange(file, 4, file.length - 8 - length), Footer.write(changed, "test"));
    }

    private static List<Row> list(Iterator<Row> rows) {
        List<Row> list = new ArrayList<>();
        rows.forEachRemaining(list::add);
        return list;
    }
}
