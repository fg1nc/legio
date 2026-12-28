package io.fginc.legio.dataset.parquet;

import io.fginc.legio.dataset.api.Row;
import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Writes rows to a Parquet file: flat columns of the {@link ParquetType}s, nullable or not.
 *
 * <pre>{@code
 * try (ParquetWriter writer = new ParquetWriter(Files.newOutputStream(file), schema, ParquetCodec.SNAPPY,
 *         ParquetWriter.ROW_GROUP_ROWS)) {
 *     writer.write(Row.of(schema.names(), 1L, "Lyon"));
 * }
 * }</pre>
 *
 * <p>Rows are buffered and written a row group at a time ({@code rowGroupRows} rows, the last one
 * fewer), each column of a row group in pages of up to {@value #PAGE_ROWS} rows. A column whose
 * values repeat (at most half as many distinct values as values) is dictionary-encoded, others are
 * {@code PLAIN}; every column chunk carries its minimum, maximum and number of nulls, which
 * {@link ParquetFile#mightMatch} uses to skip row groups. Floating columns holding {@code NaN} have no
 * minimum and maximum. {@link #close()} writes the footer and closes the stream: a file without it
 * is unreadable.
 */
public final class ParquetWriter implements Closeable {

    /** The rows of a row group by default. */
    public static final int ROW_GROUP_ROWS = 50_000;

    /** The most rows of a page. */
    public static final int PAGE_ROWS = 10_000;

    static final byte[] MAGIC = "PAR1".getBytes(StandardCharsets.US_ASCII);
    private static final int MAX_DICTIONARY = 1 << 16;

    private final OutputStream out;
    private final ParquetSchema schema;
    private final List<Stored> stored;
    private final ParquetCodec codec;
    private final int rowGroupRows;
    private final int pageRows;
    private final boolean pagesV2;
    /** By column, the physical values of the rows of the next row group. */
    private final List<List<Object>> buffered = new ArrayList<>();

    private final List<Footer.RowGroup> groups = new ArrayList<>();
    private long position;
    private long rows;
    private boolean closed;

    /// A writer of a new file to `out`; it writes the file's first bytes now.
    ///
    /// @param out stream receiving the encoded file
    /// @param schema column names, data types and nullability in output order
    /// @param codec compression algorithm for the data pages
    /// @param rowGroupRows the rows of each row group but the last, at least 1
    /// @throws IOException if the Parquet data cannot be written
    public ParquetWriter(OutputStream out, ParquetSchema schema, ParquetCodec codec, int rowGroupRows)
            throws IOException {
        this(out, schema, codec, rowGroupRows, PAGE_ROWS, false);
    }

    /** As the public constructor, with pages of {@code pageRows} rows, in format v2 or v1. */
    ParquetWriter(
            OutputStream out, ParquetSchema schema, ParquetCodec codec, int rowGroupRows, int pageRows, boolean pagesV2)
            throws IOException {
        this.out = Objects.requireNonNull(out, "out");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.codec = Objects.requireNonNull(codec, "codec");
        ParquetType.checkWritable(schema);
        this.stored = schema.columns().stream().map(Stored::written).toList();
        if (rowGroupRows < 1 || pageRows < 1) {
            throw new IllegalArgumentException("Row groups and pages hold at least one row");
        }
        this.rowGroupRows = rowGroupRows;
        this.pageRows = pageRows;
        this.pagesV2 = pagesV2;
        for (int i = 0; i < schema.columns().size(); i++) {
            buffered.add(new ArrayList<>());
        }
        put(MAGIC);
    }

    /// The rows written so far.
    ///
    /// @return an iterator over the selected rows
    public long rows() {
        return rows;
    }

    /// Writes a row: its values of the schema's columns, by name; a column the row does not have is
    /// `null`.
    ///
    /// @param row row to encode using the writer's schema
    /// @throws IllegalArgumentException when a value does not fit its column's type, or is
    ///                                  `null` in a column that is not nullable
    /// @throws IOException if the Parquet data cannot be written
    public void write(Row row) throws IOException {
        List<Object> values = new ArrayList<>(schema.columns().size());
        for (ParquetSchema.Column c : schema.columns()) {
            values.add(row.has(c.name()) ? row.get(c.name()) : null);
        }
        write(values);
    }

    /// Writes a row: its values in the schema's order.
    ///
    /// @param values field values in schema order
    /// @throws IllegalArgumentException as [#write(Row)]
    /// @throws IOException if the Parquet data cannot be written
    public void write(List<?> values) throws IOException {
        if (closed) {
            throw new IllegalStateException("Writer closed");
        }
        if (values.size() != schema.columns().size()) {
            throw new IllegalArgumentException(
                    values.size() + " values for " + schema.columns().size() + " columns");
        }
        Object[] physical = new Object[values.size()];
        for (int i = 0; i < physical.length; i++) {
            ParquetSchema.Column c = schema.columns().get(i);
            Object value = values.get(i);
            if (value == null) {
                if (!c.nullable()) {
                    throw new IllegalArgumentException("Column " + c.name() + " cannot hold null");
                }
            } else {
                try {
                    physical[i] = stored.get(i).physical(c, value);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Column " + c.name() + ": " + e.getMessage(), e);
                }
            }
        }
        for (int i = 0; i < physical.length; i++) {
            buffered.get(i).add(physical[i]);
        }
        rows++;
        if (buffered.get(0).size() >= rowGroupRows) {
            flush();
        }
    }

    /// Writes the rows buffered, then the footer, and closes the stream.
    ///
    /// @throws IOException if the Parquet data cannot be written
    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try (out) {
            if (!buffered.get(0).isEmpty()) {
                flush();
            }
            byte[] footer = Footer.write(new Footer.Meta(schema, rows, groups), "legio-dataset-parquet");
            put(footer);
            put(ByteBuffer.allocate(4)
                    .order(ByteOrder.LITTLE_ENDIAN)
                    .putInt(footer.length)
                    .array());
            put(MAGIC);
        }
    }

    private void flush() throws IOException {
        long count = buffered.get(0).size();
        List<Footer.Chunk> chunks = new ArrayList<>();
        for (int i = 0; i < schema.columns().size(); i++) {
            chunks.add(chunk(schema.columns().get(i), stored.get(i), buffered.get(i)));
            buffered.get(i).clear();
        }
        groups.add(new Footer.RowGroup(count, chunks));
    }

    private Footer.Chunk chunk(ParquetSchema.Column column, Stored stored, List<Object> values) throws IOException {
        ParquetType type = stored.physical();
        List<Object> present = new ArrayList<>(values.size());
        Object min = null;
        Object max = null;
        boolean nan = false;
        for (Object v : values) {
            if (v == null) {
                continue;
            }
            present.add(v);
            if ((v instanceof Float f && f.isNaN()) || (v instanceof Double d && d.isNaN())) {
                nan = true;
            } else {
                if (min == null || stored.compare(v, min) < 0) {
                    min = v;
                }
                if (max == null || stored.compare(v, max) > 0) {
                    max = v;
                }
            }
        }
        Map<Object, Integer> dictionary = dictionary(type, present);
        long start = position;
        long uncompressed = 0;
        long dictionaryOffset = -1;
        if (dictionary != null) {
            dictionaryOffset = position;
            List<Object> entries = new ArrayList<>(dictionary.size());
            dictionary.keySet().forEach(k -> entries.add(k instanceof ByteBuffer b ? b.array() : k));
            byte[] plain = Plain.encode(stored, entries);
            byte[] body = codec.compress(plain);
            byte[] header = new Thrift.Writer()
                    .i32(1, Footer.PAGE_DICTIONARY)
                    .i32(2, plain.length)
                    .i32(3, body.length)
                    .struct(7)
                    .i32(1, entries.size())
                    .i32(2, Footer.ENCODING_PLAIN)
                    .end()
                    .end()
                    .bytes();
            put(header);
            put(body);
            uncompressed += header.length + plain.length;
        }
        long dataOffset = position;
        int encoding = dictionary != null ? Footer.ENCODING_RLE_DICTIONARY : Footer.ENCODING_PLAIN;
        for (int from = 0; from < values.size(); from += pageRows) {
            List<Object> page = values.subList(from, Math.min(values.size(), from + pageRows));
            uncompressed += page(column, stored, page, dictionary, encoding);
        }
        List<Integer> encodings = dictionary != null
                ? List.of(Footer.ENCODING_PLAIN, Footer.ENCODING_RLE, Footer.ENCODING_RLE_DICTIONARY)
                : List.of(Footer.ENCODING_PLAIN, Footer.ENCODING_RLE);
        boolean stats = min != null && !nan;
        return new Footer.Chunk(
                codec.id,
                values.size(),
                dataOffset,
                dictionaryOffset,
                position - start,
                uncompressed,
                encodings,
                stats ? Plain.stat(type, min) : null,
                stats ? Plain.stat(type, max) : null,
                values.size() - present.size());
    }

    /** The dictionary of {@code values}, each with its index, or {@code null} when not worth it. */
    private static Map<Object, Integer> dictionary(ParquetType type, List<Object> values) {
        if (type == ParquetType.BOOLEAN || values.size() < 2) {
            return null;
        }
        Map<Object, Integer> dictionary = new LinkedHashMap<>();
        int limit = Math.min(MAX_DICTIONARY, values.size() / 2);
        for (Object v : values) {
            Object key = v instanceof byte[] b ? ByteBuffer.wrap(b) : v;
            if (dictionary.putIfAbsent(key, dictionary.size()) == null && dictionary.size() > limit) {
                return null;
            }
        }
        return dictionary;
    }

    /** Writes a data page of {@code values}; returns its uncompressed size with its header. */
    private long page(
            ParquetSchema.Column column,
            Stored stored,
            List<Object> values,
            Map<Object, Integer> dictionary,
            int encoding)
            throws IOException {
        int count = values.size();
        List<Object> present = new ArrayList<>(count);
        int[] levels = new int[count];
        for (int i = 0; i < count; i++) {
            Object v = values.get(i);
            if (v != null) {
                present.add(v);
                levels[i] = 1;
            }
        }
        byte[] definitions = column.nullable() ? Rle.encode(levels, count, 1) : new byte[0];
        byte[] encoded;
        if (dictionary != null) {
            int[] indexes = new int[present.size()];
            for (int i = 0; i < indexes.length; i++) {
                Object v = present.get(i);
                indexes[i] = dictionary.get(v instanceof byte[] b ? ByteBuffer.wrap(b) : v);
            }
            int width = Rle.width(dictionary.size() - 1);
            byte[] runs = Rle.encode(indexes, indexes.length, width);
            encoded = new byte[runs.length + 1];
            encoded[0] = (byte) width;
            System.arraycopy(runs, 0, encoded, 1, runs.length);
        } else {
            encoded = Plain.encode(stored, present);
        }
        byte[] header;
        byte[] body;
        int size;
        if (pagesV2) {
            byte[] values2 = codec.compress(encoded);
            size = definitions.length + encoded.length;
            body = concat(definitions, values2);
            header = new Thrift.Writer()
                    .i32(1, Footer.PAGE_DATA_V2)
                    .i32(2, size)
                    .i32(3, body.length)
                    .struct(8)
                    .i32(1, count)
                    .i32(2, count - present.size())
                    .i32(3, count)
                    .i32(4, encoding)
                    .i32(5, definitions.length)
                    .i32(6, 0)
                    .bool(7, codec != ParquetCodec.UNCOMPRESSED)
                    .end()
                    .end()
                    .bytes();
        } else {
            byte[] plain = column.nullable()
                    ? concat(concat(littleEndian(definitions.length), definitions), encoded)
                    : encoded;
            size = plain.length;
            body = codec.compress(plain);
            header = new Thrift.Writer()
                    .i32(1, Footer.PAGE_DATA)
                    .i32(2, size)
                    .i32(3, body.length)
                    .struct(5)
                    .i32(1, count)
                    .i32(2, encoding)
                    .i32(3, Footer.ENCODING_RLE)
                    .i32(4, Footer.ENCODING_RLE)
                    .end()
                    .end()
                    .bytes();
        }
        put(header);
        put(body);
        return (long) header.length + size;
    }

    private static byte[] littleEndian(int n) {
        return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(n).array();
    }

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] both = new byte[a.length + b.length];
        System.arraycopy(a, 0, both, 0, a.length);
        System.arraycopy(b, 0, both, a.length, b.length);
        return both;
    }

    private void put(byte[] bytes) throws IOException {
        out.write(bytes);
        position += bytes.length;
    }
}
