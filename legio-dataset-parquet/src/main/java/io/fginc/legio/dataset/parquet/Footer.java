package io.fginc.legio.dataset.parquet;

import java.io.IOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The footer of a Parquet file ({@code FileMetaData} in Thrift compact form): the schema, and for
 * each row group where each column's pages are, how they are compressed and encoded, and the
 * column's statistics. Only what this module reads and writes is kept.
 */
final class Footer {

    static final int PAGE_DATA = 0;
    static final int PAGE_DICTIONARY = 2;
    static final int PAGE_DATA_V2 = 3;

    static final int ENCODING_PLAIN = 0;
    static final int ENCODING_PLAIN_DICTIONARY = 2;
    static final int ENCODING_RLE = 3;
    static final int ENCODING_RLE_DICTIONARY = 8;

    private static final int CONVERTED_UTF8 = 0;
    private static final int CONVERTED_MAP = 1;
    private static final int CONVERTED_MAP_KEY_VALUE = 2;
    private static final int CONVERTED_LIST = 3;
    private static final int CONVERTED_ENUM = 4;
    private static final int CONVERTED_JSON = 19;
    private static final int CONVERTED_DECIMAL = 5;
    private static final int CONVERTED_DATE = 6;

    private static final int LOGICAL_MAP = 2;
    private static final int LOGICAL_LIST = 3;
    private static final int LOGICAL_DECIMAL = 5;
    private static final int LOGICAL_DATE = 6;

    private static final int PHYSICAL_INT32 = 1;
    private static final int PHYSICAL_INT64 = 2;
    private static final int PHYSICAL_BYTE_ARRAY = 6;
    static final int PHYSICAL_FIXED = 7;
    private static final int PHYSICAL_INT96 = 3;
    private static final int INT96_BYTES = 12;

    /** Digits of the longest decimals read and written, so that a small file cannot ask for endless arithmetic. */
    static final int MAX_PRECISION = 1000;

    private Footer() {}

    /**
     * One column of one row group.
     *
     * @param codec            the codec's number in the file (see {@link ParquetCodec#of})
     * @param dictionaryOffset where its dictionary page starts, -1 for none
     * @param min              statistics, {@code null} when unknown
     * @param nullCount        -1 when unknown
     */
    record Chunk(
            int codec,
            long values,
            long dataOffset,
            long dictionaryOffset,
            long compressedSize,
            long uncompressedSize,
            List<Integer> encodings,
            byte[] min,
            byte[] max,
            long nullCount) {

        /** Where its first page starts. */
        long start() {
            return dictionaryOffset > 0 && dictionaryOffset < dataOffset ? dictionaryOffset : dataOffset;
        }
    }

    record RowGroup(long rows, List<Chunk> chunks) {}

    /**
     * @param stored      how the file holds each column of the schema
     * @param annotations by column name, the logical type of the columns whose values mean something else
     *                    than what this module reads (see {@link ParquetFile#annotation})
     * @param unread      by name, what the nested and repeated columns are: neither the schema nor the row groups
     *                    hold them (see {@link ParquetFile#unreadColumns})
     */
    record Meta(
            ParquetSchema schema,
            List<Stored> stored,
            long rows,
            List<RowGroup> rowGroups,
            Map<String, String> annotations,
            Map<String, String> unread) {

        /** Of a file this module writes. */
        Meta(ParquetSchema schema, long rows, List<RowGroup> rowGroups) {
            this(schema, schema.columns().stream().map(Stored::written).toList(), rows, rowGroups, Map.of(), Map.of());
        }
    }

    // --- writing ------------------------------------------------------------------------------

    static byte[] write(Meta meta, String createdBy) {
        ParquetSchema schema = meta.schema();
        Thrift.Writer w = new Thrift.Writer();
        w.i32(1, 1);
        w.list(2, Thrift.STRUCT, schema.columns().size() + 1);
        w.element()
                .i32(3, 0)
                .string(4, "schema")
                .i32(5, schema.columns().size())
                .end();
        for (int i = 0; i < schema.columns().size(); i++) {
            ParquetSchema.Column c = schema.columns().get(i);
            Stored stored = meta.stored().get(i);
            w.element().i32(1, stored.number());
            if (stored.length() > 0) {
                w.i32(2, stored.length());
            }
            w.i32(3, c.nullable() ? 1 : 0).string(4, c.name());
            // Both the converted type, for older readers, and the logical type.
            switch (c.type()) {
                case STRING ->
                    w.i32(6, CONVERTED_UTF8).struct(10).struct(1).end().end();
                case DATE ->
                    w.i32(6, CONVERTED_DATE)
                            .struct(10)
                            .struct(LOGICAL_DATE)
                            .end()
                            .end();
                case DECIMAL ->
                    w.i32(6, CONVERTED_DECIMAL)
                            .i32(7, c.scale())
                            .i32(8, c.precision())
                            .struct(10)
                            .struct(LOGICAL_DECIMAL)
                            .i32(1, c.scale())
                            .i32(2, c.precision())
                            .end()
                            .end();
                default -> {}
            }
            w.end();
        }
        w.i64(3, meta.rows());
        w.list(4, Thrift.STRUCT, meta.rowGroups().size());
        for (RowGroup group : meta.rowGroups()) {
            long total = 0;
            for (Chunk chunk : group.chunks()) {
                total += chunk.uncompressedSize();
            }
            w.element().list(1, Thrift.STRUCT, group.chunks().size());
            for (int i = 0; i < group.chunks().size(); i++) {
                Chunk chunk = group.chunks().get(i);
                ParquetSchema.Column column = schema.columns().get(i);
                w.element().i64(2, chunk.start()).struct(3);
                w.i32(1, meta.stored().get(i).number());
                w.list(2, Thrift.I32, chunk.encodings().size());
                chunk.encodings().forEach(w::i32);
                w.list(3, Thrift.BINARY, 1).string(column.name());
                w.i32(4, chunk.codec())
                        .i64(5, chunk.values())
                        .i64(6, chunk.uncompressedSize())
                        .i64(7, chunk.compressedSize())
                        .i64(9, chunk.dataOffset());
                if (chunk.dictionaryOffset() >= 0) {
                    w.i64(11, chunk.dictionaryOffset());
                }
                w.struct(12);
                if (chunk.nullCount() >= 0) {
                    w.i64(3, chunk.nullCount());
                }
                if (chunk.max() != null && chunk.min() != null) {
                    w.binary(5, chunk.max()).binary(6, chunk.min());
                }
                w.end(); // statistics
                w.end(); // column metadata
                w.end(); // column chunk
            }
            w.i64(2, total).i64(3, group.rows()).end();
        }
        w.string(6, createdBy);
        // Statistics follow each type's own order (signed numbers, decimals included, unsigned bytes).
        w.list(7, Thrift.STRUCT, schema.columns().size());
        for (int i = 0; i < schema.columns().size(); i++) {
            w.element().struct(1).end().end();
        }
        return w.end().bytes();
    }

    // --- reading ------------------------------------------------------------------------------

    /**
     * The footer in {@code bytes}. Its structure is checked (types of fields, sizes and offsets not
     * negative); where its offsets point is checked by {@link ParquetFile}, which knows the file.
     *
     * @throws ParquetFormatException when malformed
     * @throws IOException when it describes what this module does not read
     */
    static Meta read(byte[] bytes) throws IOException {
        Map<Integer, Object> file = new Thrift.Reader(bytes, 0).struct();
        List<Object> elements = Thrift.list(file, 2);
        if (elements.isEmpty()) {
            throw new ParquetFormatException("A Parquet footer without schema");
        }
        long children = Thrift.optional(struct(elements.get(0), "schema element"), 5, 0);
        List<ParquetSchema.Column> columns = new ArrayList<>();
        List<Stored> stored = new ArrayList<>();
        Map<String, String> annotations = new LinkedHashMap<>();
        Map<String, String> unread = new LinkedHashMap<>();
        // Row groups have a chunk per leaf of the schema, those of nested columns included.
        BitSet read = new BitSet();
        int leaves = 0;
        int next = 1;
        for (long c = 0; c < children; c++) {
            if (next >= elements.size()) {
                throw new ParquetFormatException("A schema that announces more columns than it has");
            }
            Map<Integer, Object> element = struct(elements.get(next), "schema element");
            String nested = nested(element);
            if (nested != null) {
                String name = name(element);
                if (unread.put(name, nested) != null) {
                    throw new ParquetFormatException("A bad schema: Column " + name + " twice");
                }
                int end = end(elements, next);
                for (; next < end; next++) {
                    if (struct(elements.get(next), "schema element").containsKey(1)) {
                        leaves++;
                    }
                }
                continue;
            }
            next++;
            read.set(leaves++);
            ParquetSchema.Column column = column(element);
            columns.add(column);
            stored.add(stored(element, column));
            String annotation = annotation(element);
            if (annotation != null) {
                annotations.put(column.name(), annotation);
            }
        }
        if (next != elements.size()) {
            throw new ParquetFormatException("A schema that announces fewer columns than it has");
        }
        if (columns.isEmpty() && !unread.isEmpty()) {
            throw new IOException("No column to read, only nested or repeated ones: " + unread);
        }
        ParquetSchema schema;
        try {
            schema = new ParquetSchema(columns);
        } catch (RuntimeException e) {
            throw new ParquetFormatException("A bad schema: " + e.getMessage(), e);
        }
        for (ParquetSchema.Column column : columns) {
            if (unread.containsKey(column.name())) {
                throw new ParquetFormatException("A bad schema: Column " + column.name() + " twice");
            }
        }
        List<RowGroup> groups = new ArrayList<>();
        for (Object g : Thrift.list(file, 4)) {
            Map<Integer, Object> group = struct(g, "row group");
            List<Object> chunks = Thrift.list(group, 1);
            if (chunks.size() != leaves) {
                throw new ParquetFormatException("A row group of " + chunks.size() + " columns for " + leaves);
            }
            List<Chunk> kept = new ArrayList<>();
            for (int leaf = read.nextSetBit(0); leaf >= 0; leaf = read.nextSetBit(leaf + 1)) {
                Map<Integer, Object> chunk = struct(chunks.get(leaf), "column chunk");
                if (Thrift.string(chunk, 1) != null) {
                    throw new IOException("Column chunks in other files are not supported");
                }
                Map<Integer, Object> meta = Thrift.struct(chunk, 3);
                if (meta == null) {
                    throw new ParquetFormatException("A column chunk without metadata");
                }
                kept.add(chunk(meta, stored.get(kept.size()).physical()));
            }
            groups.add(new RowGroup(Thrift.required(group, 3, Long.MAX_VALUE), kept));
        }
        return new Meta(
                schema,
                stored,
                Thrift.required(file, 3, Long.MAX_VALUE),
                groups,
                Map.copyOf(annotations),
                Collections.unmodifiableMap(unread));
    }

    /** What a column of several values or fields is, {@code null} for a flat one. */
    private static String nested(Map<Integer, Object> e) {
        boolean group = Thrift.optional(e, 5, 0) != 0;
        if (!group && Thrift.optional(e, 3, 0) != 2) {
            return null;
        }
        Map<Integer, Object> logical = Thrift.struct(e, 10);
        long converted = Thrift.optional(e, 6, -1);
        if (converted == CONVERTED_LIST || logical != null && logical.containsKey(LOGICAL_LIST)) {
            return "LIST";
        }
        if (converted == CONVERTED_MAP
                || converted == CONVERTED_MAP_KEY_VALUE
                || logical != null && logical.containsKey(LOGICAL_MAP)) {
            return "MAP";
        }
        return group ? "STRUCT" : "REPEATED";
    }

    /** Where the elements of the column at {@code start}, listed depth first, end. */
    private static int end(List<Object> elements, int start) throws IOException {
        long pending = 1;
        int next = start;
        for (; pending > 0; next++) {
            if (pending > elements.size() - next) {
                throw new ParquetFormatException("A schema that announces more columns than it has");
            }
            long children = Thrift.optional(struct(elements.get(next), "schema element"), 5, 0);
            if (children < 0 || children > elements.size()) {
                throw new ParquetFormatException("A schema element of " + children + " children");
            }
            pending += children - 1;
        }
        return next;
    }

    @SuppressWarnings("unchecked")
    private static Map<Integer, Object> struct(Object value, String what) throws IOException {
        if (!(value instanceof Map<?, ?> map)) {
            throw new ParquetFormatException("A " + what + " that is not a struct");
        }
        return (Map<Integer, Object>) map;
    }

    private static String name(Map<Integer, Object> e) throws IOException {
        String name = Thrift.string(e, 4);
        if (name == null) {
            throw new ParquetFormatException("A column without name");
        }
        return name;
    }

    private static ParquetSchema.Column column(Map<Integer, Object> e) throws IOException {
        String name = name(e);
        boolean nullable = Thrift.optional(e, 3, 0) == 1;
        int physical = physical(e);
        if (isDate(e)) {
            if (physical != PHYSICAL_INT32) {
                throw new ParquetFormatException("Column " + name + ": a DATE of physical type " + physical);
            }
            return new ParquetSchema.Column(name, ParquetType.DATE, nullable);
        }
        if (isDecimal(e)) {
            return decimal(e, name, nullable);
        }
        ParquetType type = switch (physical) {
            case 0 -> ParquetType.BOOLEAN;
            case 1 -> ParquetType.INT32;
            case 2 -> ParquetType.INT64;
            case 4 -> ParquetType.FLOAT;
            case 5 -> ParquetType.DOUBLE;
            case 6 -> text(e) ? ParquetType.STRING : ParquetType.BINARY;
            // As bytes, with an annotation: one such column must not make the others unreadable.
            case PHYSICAL_INT96, PHYSICAL_FIXED -> ParquetType.BINARY;
            default -> throw new IOException("Column " + name + ": physical type " + physical + " is not supported");
        };
        return new ParquetSchema.Column(name, type, nullable);
    }

    private static ParquetSchema.Column decimal(Map<Integer, Object> e, String name, boolean nullable)
            throws IOException {
        Map<Integer, Object> logical = Thrift.struct(e, 10);
        Map<Integer, Object> type = logical == null ? null : Thrift.struct(logical, LOGICAL_DECIMAL);
        long scale = type == null ? Thrift.optional(e, 7, 0) : Thrift.optional(type, 1, 0);
        long precision = type == null ? Thrift.optional(e, 8, 0) : Thrift.optional(type, 2, 0);
        int physical = physical(e);
        int most = switch (physical) {
            case PHYSICAL_INT32 -> 9;
            case PHYSICAL_INT64 -> 18;
            case PHYSICAL_BYTE_ARRAY -> MAX_PRECISION;
            case PHYSICAL_FIXED -> (int) Math.min(MAX_PRECISION, Math.floor((8.0 * length(e) - 1) * Math.log10(2)));
            default -> throw new ParquetFormatException("Column " + name + ": a DECIMAL of physical type " + physical);
        };
        if (precision < 1 || precision > most || scale < 0 || scale > precision) {
            throw new ParquetFormatException("Column " + name + ": DECIMAL(" + precision + ", " + scale
                    + ") of physical type " + physical + ", whose precision is from 1 to " + most);
        }
        return new ParquetSchema.Column(name, ParquetType.DECIMAL, nullable, (int) precision, (int) scale);
    }

    private static Stored stored(Map<Integer, Object> e, ParquetSchema.Column column) throws IOException {
        return switch (column.type()) {
            case DATE -> new Stored(ParquetType.INT32, 0, ParquetType.DATE, 0);
            case DECIMAL ->
                new Stored(
                        switch (physical(e)) {
                            case PHYSICAL_INT32 -> ParquetType.INT32;
                            case PHYSICAL_INT64 -> ParquetType.INT64;
                            default -> ParquetType.BINARY;
                        },
                        physical(e) == PHYSICAL_FIXED ? length(e) : 0,
                        ParquetType.DECIMAL,
                        column.scale());
            case BINARY ->
                new Stored(
                        ParquetType.BINARY,
                        switch (physical(e)) {
                            case PHYSICAL_INT96 -> INT96_BYTES;
                            case PHYSICAL_FIXED -> length(e);
                            default -> 0;
                        },
                        ParquetType.BINARY,
                        0);
            default -> Stored.as(column.type());
        };
    }

    private static int physical(Map<Integer, Object> e) throws IOException {
        return (int) Thrift.optional(e, 1, -1);
    }

    /** The bytes of a value of a fixed-length array. */
    private static int length(Map<Integer, Object> e) throws IOException {
        int length = (int) Thrift.optional(e, 2, 0);
        if (length < 1) {
            throw new ParquetFormatException("A fixed-length array of " + length + " bytes");
        }
        return length;
    }

    private static boolean isDate(Map<Integer, Object> e) throws IOException {
        return means(e, LOGICAL_DATE, CONVERTED_DATE);
    }

    private static boolean isDecimal(Map<Integer, Object> e) throws IOException {
        return means(e, LOGICAL_DECIMAL, CONVERTED_DECIMAL);
    }

    /** Whether {@code e} is annotated as {@code logical}, or as {@code converted} in a file older than logical types. */
    private static boolean means(Map<Integer, Object> e, int logical, int converted) throws IOException {
        Map<Integer, Object> union = Thrift.struct(e, 10);
        return union != null && !union.isEmpty() ? union.containsKey(logical) : Thrift.optional(e, 6, -1) == converted;
    }

    /** Whether a byte array column holds UTF-8 text: a STRING, ENUM or JSON annotation. */
    private static boolean text(Map<Integer, Object> e) {
        long converted = Thrift.optional(e, 6, -1);
        Map<Integer, Object> logical = Thrift.struct(e, 10);
        return converted == CONVERTED_UTF8
                || converted == CONVERTED_ENUM
                || converted == CONVERTED_JSON
                || (logical != null && (logical.containsKey(1) || logical.containsKey(4) || logical.containsKey(12)));
    }

    /**
     * The type this module gives as raw values, or {@code null}: none for text, dates, decimals and signed integers,
     * whose values are read as what they are.
     */
    private static String annotation(Map<Integer, Object> e) throws IOException {
        if (physical(e) == PHYSICAL_INT96) {
            return "INT96";
        }
        String logical = logical(e);
        return logical == null && physical(e) == PHYSICAL_FIXED && !isDecimal(e) ? "FIXED_LEN_BYTE_ARRAY" : logical;
    }

    private static String logical(Map<Integer, Object> e) {
        Object logical = e.get(10);
        if (logical instanceof Map<?, ?> union && !union.isEmpty()) {
            Object kind = union.keySet().iterator().next();
            if (!(kind instanceof Integer id)) {
                return "an unknown logical type";
            }
            return switch (id) {
                case 1, 4, LOGICAL_DECIMAL, LOGICAL_DATE, 12 -> null; // 1, 4 and 12: STRING, ENUM, JSON
                case 2 -> "MAP";
                case 3 -> "LIST";
                case 7 -> "TIME";
                case 8 -> "TIMESTAMP";
                case 10 ->
                    union.get(id) instanceof Map<?, ?> integer && Boolean.TRUE.equals(integer.get(2))
                            ? null
                            : "an unsigned integer";
                case 11 -> "UNKNOWN";
                case 13 -> "BSON";
                case 14 -> "UUID";
                case 15 -> "FLOAT16";
                default -> "logical type " + id;
            };
        }
        long converted = Thrift.optional(e, 6, -1);
        return switch ((int) converted) {
            case -1, CONVERTED_UTF8, CONVERTED_ENUM, CONVERTED_JSON, CONVERTED_DECIMAL, CONVERTED_DATE -> null;
            case 15, 16, 17, 18 -> null; // INT_8 to INT_64
            case 7, 8 -> "TIME";
            case 9, 10 -> "TIMESTAMP";
            case 11, 12, 13, 14 -> "an unsigned integer";
            default -> "converted type " + converted;
        };
    }

    private static Chunk chunk(Map<Integer, Object> meta, ParquetType physical) throws IOException {
        List<Integer> encodings = new ArrayList<>();
        for (Object e : Thrift.list(meta, 2)) {
            if (!(e instanceof Long encoding)) {
                throw new ParquetFormatException("An encoding that is not an integer");
            }
            encodings.add(encoding.intValue());
        }
        Map<Integer, Object> stats = Thrift.struct(meta, 12);
        byte[] min = null;
        byte[] max = null;
        long nulls = -1;
        if (stats != null) {
            min = Thrift.binary(stats, 6);
            max = Thrift.binary(stats, 5);
            if ((min == null || max == null) && physical != ParquetType.STRING && physical != ParquetType.BINARY) {
                // The older fields hold signed orders only: fine for numbers, not for bytes.
                min = Thrift.binary(stats, 2);
                max = Thrift.binary(stats, 1);
            }
            nulls = Thrift.optional(stats, 3, -1);
        }
        return new Chunk(
                Thrift.size(meta, 4),
                Thrift.required(meta, 5, Long.MAX_VALUE),
                Thrift.required(meta, 9, Long.MAX_VALUE),
                Thrift.optional(meta, 11, -1),
                Thrift.required(meta, 7, Long.MAX_VALUE),
                Thrift.required(meta, 6, Long.MAX_VALUE),
                encodings,
                min,
                max,
                nulls);
    }
}
