package io.fginc.legio.dataset.parquet;

import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;

/**
 * Reads the flat columns of a Parquet file, a page at a time, only the columns asked for.
 *
 * <pre>{@code
 * try (ParquetFile file = ParquetFile.open(path)) {
 *     Iterator<Row> rows = file.rows(List.of("id", "amount"), Filter.gt("amount", 100.0));
 *     ...
 * }
 * }</pre>
 *
 * <p>It reads what common writers produce for flat schemas: the physical types {@code BOOLEAN},
 * {@code INT32}, {@code INT64}, {@code FLOAT}, {@code DOUBLE} and {@code BYTE_ARRAY} (a
 * {@link String} when annotated as text, else {@code byte[]}); {@code DATE} columns as
 * {@link java.time.LocalDate}s; {@code DECIMAL} columns, fixed-length arrays included, as
 * {@link java.math.BigDecimal}s of the scale of the column; required and optional columns; data
 * pages v1 and v2; the {@code PLAIN}, dictionary ({@code PLAIN_DICTIONARY}, {@code RLE_DICTIONARY})
 * and {@code RLE} (booleans) encodings; uncompressed, Snappy and gzip pages. Nested and repeated
 * columns are left out of the schema and of the rows, and {@link #unreadColumns} names them. Other files
 * (only such columns, delta encodings, other codecs, encryption)
 * fail with an {@link IOException} saying what is missing. Other logical annotations
 * (times, timestamps, unsigned integers) are ignored: such columns read as their physical type.
 * {@code INT96} and the other fixed-length arrays read as {@code byte[]}. {@link #annotation} tells all of them.
 *
 * <p><b>Untrusted files.</b> Every size and count the file declares is checked before it is
 * allocated: against the file's own size, against what compressed bytes can give, and against
 * {@link ParquetLimits}. A malformed file, one that announces more rows or bytes than it holds, or
 * one over the limits fails with a {@link ParquetFormatException}; the heap of the reader is not at
 * its mercy.
 *
 * <p><b>Memory.</b> Rows are decoded as they are iterated: each column read holds one decoded page
 * and its dictionary, whatever the size of the row group, and all of them together hold at most
 * {@link ParquetLimits#maxValues()} values. Columns neither asked for nor read by the filter are not
 * read at all.
 *
 * <p>Not thread-safe; {@link #close()} closes the file.
 */
public final class ParquetFile implements Closeable {

    private final Path path;
    private final SeekableByteChannel channel;
    private final Footer.Meta meta;
    private final ParquetLimits limits;
    private final List<String> names;

    private ParquetFile(Path path, SeekableByteChannel channel, Footer.Meta meta, ParquetLimits limits) {
        this.path = path;
        this.channel = channel;
        this.meta = meta;
        this.limits = limits;
        this.names = meta.schema().names();
    }

    /// Opens `path` and reads its footer, within the [ParquetLimits#DEFAULT] limits.
    ///
    /// @param path path to a readable Parquet file
    /// @return an open file that the caller must close
    /// @throws IOException if the Parquet file cannot be read
    public static ParquetFile open(Path path) throws IOException {
        return open(path, ParquetLimits.DEFAULT);
    }

    /// Opens `path` and reads its footer; its row groups are read within `limits`.
    ///
    /// @param path path to a readable Parquet file
    /// @param limits per-page limits on decoded values and bytes
    /// @return an open file that the caller must close
    /// @throws ParquetFormatException when the file is malformed
    /// @throws IOException when it cannot be read, or uses what this class does not read
    public static ParquetFile open(Path path, ParquetLimits limits) throws IOException {
        Objects.requireNonNull(limits, "limits");
        SeekableByteChannel channel = Files.newByteChannel(path);
        try {
            long size = channel.size();
            if (size < 12) {
                throw new ParquetFormatException(path + " is too short for a Parquet file (" + size + " bytes)");
            }
            byte[] head = read(channel, 0, 4);
            byte[] tail = read(channel, size - 8, 8);
            if (!Arrays.equals(head, ParquetWriter.MAGIC)
                    || !Arrays.equals(Arrays.copyOfRange(tail, 4, 8), ParquetWriter.MAGIC)) {
                String what = Arrays.equals(Arrays.copyOfRange(tail, 4, 8), new byte[] {'P', 'A', 'R', 'E'})
                        ? "an encrypted Parquet file, which is not supported"
                        : "not a Parquet file";
                throw new ParquetFormatException(path + " is " + what);
            }
            int length =
                    ByteBuffer.wrap(tail, 0, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
            if (length <= 0 || length > size - 12) {
                throw new ParquetFormatException(path + ": bad footer length " + length);
            }
            Footer.Meta meta;
            try {
                meta = Footer.read(read(channel, size - 8 - length, length));
                checkChunks(meta, size - 8 - length);
            } catch (IOException | RuntimeException e) {
                throw failure(path + ": ", e);
            }
            return new ParquetFile(path, channel, meta, limits);
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    /**
     * Checks that every column chunk lies between the magic number and the footer, at {@code end}, and
     * that no two chunks share bytes: a small file cannot make many columns of the same few pages.
     */
    private static void checkChunks(Footer.Meta meta, long end) throws IOException {
        List<long[]> spans = new ArrayList<>();
        for (Footer.RowGroup group : meta.rowGroups()) {
            for (Footer.Chunk chunk : group.chunks()) {
                long start = chunk.start();
                if (start < ParquetWriter.MAGIC.length || chunk.compressedSize() > end - start) {
                    throw new ParquetFormatException("a column chunk of " + chunk.compressedSize() + " bytes at "
                            + start + ", outside the " + end + " bytes before the footer");
                }
                if (chunk.compressedSize() > 0) {
                    spans.add(new long[] {start, start + chunk.compressedSize()});
                }
            }
        }
        spans.sort(Comparator.comparingLong(span -> span[0]));
        for (int i = 1; i < spans.size(); i++) {
            if (spans.get(i)[0] < spans.get(i - 1)[1]) {
                throw new ParquetFormatException("two column chunks share the bytes from " + spans.get(i)[0]);
            }
        }
    }

    /**
     * {@code e} with {@code context} before its message: a {@link ParquetFormatException} when the
     * file is at fault (it was one, or a runtime exception of malformed data), else an {@link IOException}.
     */
    private static IOException failure(String context, Exception e) {
        return e instanceof ParquetFormatException || e instanceof RuntimeException
                ? new ParquetFormatException(context + e.getMessage(), e)
                : new IOException(context + e.getMessage(), e);
    }

    /// Its columns.
    ///
    /// @return the ordered schema of the file
    public ParquetSchema schema() {
        return meta.schema();
    }

    /// The logical type of a column whose values are not what [#schema()] suggests: reading ignores it
    /// and gives the physical value. A `TIMESTAMP` comes as a number of units since 1970-01-01, an unsigned
    /// integer as a signed one, an `INT96` or a `UUID` as its bytes. Empty for a column
    /// of plain numbers, booleans, text, bytes, dates or decimals.
    ///
    /// @param column exact name of a column of the file
    /// @return the ignored annotation, for a message
    /// @throws IllegalArgumentException when the file has no such column
    public Optional<String> annotation(String column) {
        if (!names.contains(column)) {
            throw new IllegalArgumentException("No column '" + column + "' in " + names);
        }
        return Optional.ofNullable(meta.annotations().get(column));
    }

    /// The columns this class cannot read: lists, maps, structures and repeated values. Neither [#schema()]
    /// nor the rows hold them, and asking for one, in a projection or a filter, fails. Check that this is
    /// empty before taking the rows for a whole copy of the file.
    ///
    /// @return by name, in the order of the file, `LIST`, `MAP`, `STRUCT` or `REPEATED`
    public Map<String, String> unreadColumns() {
        return meta.unread();
    }

    /// Its rows.
    ///
    /// @return the total row count
    public long rows() {
        return meta.rows();
    }

    /// Its row groups.
    ///
    /// @return the file's row groups in storage order
    public int rowGroups() {
        return meta.rowGroups().size();
    }

    /// The rows of row group `rowGroup`.
    ///
    /// @param rowGroup zero-based row group index
    /// @return the number of rows in the selected row group
    public long rows(int rowGroup) {
        return meta.rowGroups().get(rowGroup).rows();
    }

    /// Whether row group `rowGroup` may hold rows that pass `filter`, from its columns' statistics:
    /// `false` only when none can. A condition on a column without statistics, or a comparison with a value
    /// of another kind, may match.
    ///
    /// @param rowGroup zero-based row group index
    /// @param filter condition applied to the decoded rows
    /// @return whether the group's statistics leave a possible match
    public boolean mightMatch(int rowGroup, Filter filter) {
        return filter == null || mightMatch(meta.rowGroups().get(rowGroup), filter.withoutNot());
    }

    private boolean mightMatch(Footer.RowGroup group, Filter filter) {
        return switch (filter) {
            case Filter.And(List<Filter> filters) -> filters.stream().allMatch(f -> mightMatch(group, f));
            case Filter.Or(List<Filter> filters) -> filters.stream().anyMatch(f -> mightMatch(group, f));
            case Filter.Not(Filter inner) -> true;
            case Filter.Compare(String column, Filter.Op op, Object value) -> mightMatch(group, column, op, value);
            case Filter.IsNull(String column, boolean negated) -> {
                int index = index(column);
                yield index < 0 || (negated ? !onlyNulls(group, index) : !noNull(group, index));
            }
        };
    }

    private static boolean onlyNulls(Footer.RowGroup group, int column) {
        long nulls = group.chunks().get(column).nullCount();
        return nulls >= 0 && nulls >= group.rows();
    }

    private boolean noNull(Footer.RowGroup group, int column) {
        return group.chunks().get(column).nullCount() == 0
                || !meta.schema().columns().get(column).nullable();
    }

    private boolean mightMatch(Footer.RowGroup group, String column, Filter.Op op, Object value) {
        int index = index(column);
        if (index < 0) {
            return true;
        }
        Footer.Chunk chunk = group.chunks().get(index);
        if (onlyNulls(group, index)) {
            return false; // no comparison is true
        }
        ParquetType type = meta.schema().columns().get(index).type();
        Object min;
        Object max;
        try {
            Stored stored = meta.stored().get(index);
            min = stored.bound(chunk.min());
            max = stored.bound(chunk.max());
        } catch (IOException e) {
            return true; // reading the rows will say what is wrong
        }
        if (min == null || max == null) {
            return true;
        }
        // UINT_32/64 statistics use unsigned order, while rows expose signed physical values.
        // The orders agree within each half. Across the sign bit the bounds are reversed and
        // cannot exclude any physical value, regardless of how the writer annotated the column.
        if (type != ParquetType.FLOAT && type != ParquetType.DOUBLE && Filter.compare(min, max) > 0) {
            return true;
        }
        // A writer may store either zero for a range ending at zero: take the widest.
        if (min instanceof Float f && f == 0f || min instanceof Double d && d == 0d) {
            min = type == ParquetType.FLOAT ? (Object) (-0.0f) : (Object) (-0.0d);
        }
        if (max instanceof Float f && f == 0f || max instanceof Double d && d == 0d) {
            max = type == ParquetType.FLOAT ? (Object) 0.0f : (Object) 0.0d;
        }
        try {
            // Parquet bounds can omit NaNs. A matching NaN therefore keeps the group even
            // when no value in the reported range can pass the filter.
            if ((type == ParquetType.FLOAT || type == ParquetType.DOUBLE)
                    && op.holds(Filter.compare(Double.NaN, value))) {
                return true;
            }
            int low = Filter.compare(min, value);
            int high = Filter.compare(max, value);
            return switch (op) {
                case EQ -> low <= 0 && high >= 0;
                case NE -> !(low == 0 && high == 0);
                case LT -> low < 0;
                case LE -> low <= 0;
                case GT -> high > 0;
                case GE -> high >= 0;
            };
        } catch (IllegalArgumentException e) {
            return true; // reading the rows will say what is wrong
        }
    }

    private int index(String column) {
        int index = names.indexOf(column);
        if (index < 0) {
            for (int i = 0; i < names.size(); i++) {
                if (names.get(i).equalsIgnoreCase(column)) {
                    return i;
                }
            }
        }
        return index;
    }

    /// The rows of the file that pass `filter` (all when `null`), every column. As [#rows(List, Filter)]
    /// with all the columns.
    ///
    /// @param filter condition applied to the decoded rows
    /// @return an iterator over the selected rows
    public Iterator<Row> rows(Filter filter) {
        return rows(null, filter);
    }

    /// The rows of the file that pass `filter` (all when `null`), holding only `columns` (all when
    /// `null`), a page at a time; the row groups that [#mightMatch] rules out are skipped. See [#rows(int,
    /// List, Filter)].
    ///
    /// @param columns column definitions or names in the required order
    /// @param filter condition applied to the decoded rows
    /// @return an iterator over the selected rows
    /// @throws IllegalArgumentException when the file has no column of one of `columns`
    public Iterator<Row> rows(List<String> columns, Filter filter) {
        Projection projection = projection(columns, filter);
        return new Iterator<>() {
            private int next;
            private Iterator<Row> current = List.<Row>of().iterator();

            @Override
            public boolean hasNext() {
                while (!current.hasNext()) {
                    while (next < rowGroups() && !mightMatch(next, filter)) {
                        next++;
                    }
                    if (next >= rowGroups()) {
                        return false;
                    }
                    current = new GroupRows(next++, projection, filter);
                }
                return true;
            }

            @Override
            public Row next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                return current.next();
            }
        };
    }

    /// The rows of row group `rowGroup` that pass `filter` (all when `null`),
    /// holding only `columns` (all when `null`), in that order.
    ///
    /// Rows are decoded as they are asked for, a page at a time: only the pages of
    /// `columns` and of the columns `filter` reads are read, and each such column holds
    /// one decoded page (and its dictionary) at a time. Reading errors are thrown as
    /// [UncheckedIOException]s, around a [ParquetFormatException] when the file is at
    /// fault.
    ///
    /// @param rowGroup zero-based row group index
    /// @param columns names of columns of the file (in any case), or `null` for all
    /// @param filter condition applied to the decoded rows
    /// @return an iterator over the selected rows
    /// @throws IllegalArgumentException when the file has no column of one of `columns`
    public Iterator<Row> rows(int rowGroup, List<String> columns, Filter filter) {
        Objects.checkIndex(rowGroup, rowGroups());
        return new GroupRows(rowGroup, projection(columns, filter), filter);
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }

    @Override
    public String toString() {
        return "ParquetFile[" + path + ", " + rows() + " rows in " + rowGroups() + " row groups]";
    }

    // --- projection ---------------------------------------------------------------------------

    /**
     * Which columns are decoded, and which of them make the rows.
     *
     * @param decoded the indexes in the file of the columns decoded: the projection, then the
     *                columns only the filter reads
     * @param names   the names of the decoded columns, in that order
     * @param kept    how many of the decoded columns make the rows (the first ones)
     */
    private record Projection(int[] decoded, List<String> names, int kept) {

        List<String> keptNames() {
            return names.subList(0, kept);
        }
    }

    private Projection projection(List<String> columns, Filter filter) {
        List<Integer> decoded = new ArrayList<>();
        if (columns == null) {
            for (int i = 0; i < names.size(); i++) {
                decoded.add(i);
            }
        } else {
            for (String column : columns) {
                int index = index(Objects.requireNonNull(column, "column"));
                if (index < 0) {
                    refuseUnread(column);
                    throw new IllegalArgumentException(path + " has no column " + column + ", only " + names);
                }
                if (decoded.contains(index)) {
                    throw new IllegalArgumentException("Column " + column + " asked twice");
                }
                decoded.add(index);
            }
        }
        int kept = decoded.size();
        if (filter != null) {
            for (String column : filter.columns()) {
                int index = index(column);
                if (index < 0) {
                    refuseUnread(column);
                }
                // A column the file lacks reads as absent, as it would in a row of all the columns.
                if (index >= 0 && !decoded.contains(index)) {
                    decoded.add(index);
                }
            }
        }
        int[] indexes = decoded.stream().mapToInt(Integer::intValue).toArray();
        List<String> decodedNames = decoded.stream().map(names::get).toList();
        return new Projection(indexes, decodedNames, kept);
    }

    private void refuseUnread(String column) {
        meta.unread().forEach((name, kind) -> {
            if (name.equalsIgnoreCase(column)) {
                throw new IllegalArgumentException(
                        path + ": column " + name + " is a " + kind + ", which is not supported");
            }
        });
    }

    /**
     * As many rows as row group {@code rowGroup} holds, without any column. Its smallest column is read to count them:
     * the footer may announce more.
     */
    Iterator<Row> emptyRows(int rowGroup) {
        List<Footer.Chunk> chunks = meta.rowGroups().get(rowGroup).chunks();
        int smallest = 0;
        for (int c = 1; c < chunks.size(); c++) {
            if (chunks.get(c).compressedSize() < chunks.get(smallest).compressedSize()) {
                smallest = c;
            }
        }
        return new GroupRows(rowGroup, new Projection(new int[] {smallest}, List.of(names.get(smallest)), 0), null);
    }

    /** The rows of a row group, decoded a row at a time from a page of each column. */
    private final class GroupRows implements Iterator<Row> {
        private final int rowGroup;
        private final Projection projection;
        private final Filter filter;
        private final long count;
        private final ColumnPages[] columns;
        private long read;
        private Row next;

        GroupRows(int rowGroup, Projection projection, Filter filter) {
            this.rowGroup = rowGroup;
            this.projection = projection;
            this.filter = filter;
            Footer.RowGroup group = meta.rowGroups().get(rowGroup);
            this.count = group.rows();
            this.columns = new ColumnPages[projection.decoded().length];
            Held held = new Held(limits.heldValues());
            for (int c = 0; c < columns.length; c++) {
                int index = projection.decoded()[c];
                columns[c] = new ColumnPages(
                        meta.schema().columns().get(index),
                        meta.stored().get(index),
                        group.chunks().get(index),
                        count,
                        held);
            }
        }

        @Override
        public boolean hasNext() {
            while (next == null && read < count) {
                Object[] values = new Object[columns.length];
                for (int c = 0; c < columns.length; c++) {
                    try {
                        values[c] = columns[c].next();
                    } catch (IOException | RuntimeException e) {
                        throw new UncheckedIOException(failure(
                                path + ", row group " + rowGroup + ", column "
                                        + projection.names().get(c) + ": ",
                                e));
                    }
                }
                read++;
                Row row = new Row(projection.names(), Arrays.asList(values));
                if (filter == null || filter.test(row)) {
                    next = projection.kept() == values.length
                            ? row
                            : new Row(
                                    projection.keptNames(),
                                    Arrays.asList(values).subList(0, projection.kept()));
                }
            }
            return next != null;
        }

        @Override
        public Row next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            Row row = next;
            next = null;
            return row;
        }
    }

    // --- decoding a column chunk, a page at a time --------------------------------------------

    /**
     * The values of a column chunk, read and decoded a page at a time: it holds one page's values
     * and the column's dictionary, never the chunk.
     */
    private final class ColumnPages {
        private static final Object[] NONE = {};
        /** The bytes first read for a page header; most take a few dozen. */
        private static final int HEADER_BYTES = 256;

        private final ParquetSchema.Column column;
        private final Stored stored;
        private final Footer.Chunk chunk;
        private final long count;
        private final long end;
        private final Held held;
        private long position;
        private ParquetCodec codec;
        private long decoded;
        private Object[] dictionary;
        private Object[] values = NONE;
        private int at;

        ColumnPages(ParquetSchema.Column column, Stored stored, Footer.Chunk chunk, long count, Held held) {
            this.column = column;
            this.stored = stored;
            this.held = held;
            this.chunk = chunk;
            this.count = count;
            // Within the file (checked when opened).
            this.position = chunk.start();
            this.end = chunk.start() + chunk.compressedSize();
        }

        /** The next value of the column. */
        Object next() throws IOException {
            while (at == values.length) {
                nextPage();
            }
            return values[at++];
        }

        private void nextPage() throws IOException {
            if (codec == null) {
                codec = ParquetCodec.of(chunk.codec());
                if (codec == null) {
                    throw new IOException("codec " + chunk.codec() + " (LZO, Brotli, LZ4 or Zstd) is not supported");
                }
            }
            if (position >= end) {
                throw new ParquetFormatException("pages end after " + decoded + " of " + count + " values");
            }
            int maxPage = limits.pageBytes();
            PageHeader page = header(maxPage);
            Map<Integer, Object> header = page.fields();
            long start = position + page.length();
            int uncompressed = Thrift.size(header, 2);
            int compressed = Thrift.size(header, 3);
            if (compressed > end - start) {
                throw new ParquetFormatException("a page past the end of its column chunk");
            }
            if (uncompressed > maxPage || compressed > maxPage) {
                throw new ParquetFormatException("a page of " + Math.max(uncompressed, compressed)
                        + " bytes, over the limit of " + maxPage + " (see ParquetLimits)");
            }
            byte[] body = read(channel, start, compressed);
            position = start + compressed;
            switch ((int) Thrift.required(header, 1)) {
                case Footer.PAGE_DICTIONARY -> {
                    Map<Integer, Object> h = required(Thrift.struct(header, 7), "dictionary");
                    int n = Thrift.size(h, 1);
                    held.replace(dictionary == null ? 0 : dictionary.length, n, "a dictionary");
                    byte[] data = codec.decompress(body, uncompressed);
                    dictionary = Plain.decode(stored, data, 0, data.length, n);
                }
                case Footer.PAGE_DATA -> {
                    Map<Integer, Object> h = required(Thrift.struct(header, 5), "data");
                    int n = room(Thrift.size(h, 1));
                    int encoding = Thrift.size(h, 2);
                    byte[] data = codec.decompress(body, uncompressed);
                    int offset = 0;
                    int[] levels = null;
                    if (column.nullable()) {
                        if (Thrift.optional(h, 3, Footer.ENCODING_RLE) != Footer.ENCODING_RLE) {
                            throw new IOException("definition levels not RLE-encoded");
                        }
                        int length = littleEndian(data, offset);
                        levels = new int[n];
                        Rle.decode(data, offset + 4, offset + 4 + length, 1, n, levels);
                        offset += 4 + length;
                    }
                    page(values(n, levels, stored, encoding, data, offset, data.length, dictionary));
                }
                case Footer.PAGE_DATA_V2 -> {
                    Map<Integer, Object> h = required(Thrift.struct(header, 8), "data v2");
                    int n = room(Thrift.size(h, 1));
                    int encoding = Thrift.size(h, 4);
                    int definitionBytes = Thrift.size(h, 5);
                    int repetitionBytes = Thrift.size(h, 6);
                    boolean isCompressed = !Boolean.FALSE.equals(h.get(7));
                    long levelBytesLong = (long) definitionBytes + repetitionBytes;
                    if (levelBytesLong > body.length || levelBytesLong > uncompressed) {
                        throw new ParquetFormatException(
                                "levels of " + levelBytesLong + " bytes past the end of the page");
                    }
                    int levelBytes = (int) levelBytesLong;
                    int[] levels = null;
                    if (column.nullable()) {
                        levels = new int[n];
                        Rle.decode(body, repetitionBytes, levelBytes, 1, n, levels);
                    }
                    byte[] rest = Arrays.copyOfRange(body, levelBytes, body.length);
                    byte[] data = isCompressed ? codec.decompress(rest, uncompressed - levelBytes) : rest;
                    page(values(n, levels, stored, encoding, data, 0, data.length, dictionary));
                }
                default -> {
                    // An index page, or one this reader does not know: skipped.
                }
            }
        }

        /**
         * The page header at {@code position}, read from its first bytes, then from more while it
         * goes past them, up to the end of the chunk and {@code maxPage} bytes.
         */
        private PageHeader header(int maxPage) throws IOException {
            long left = end - position;
            int length = (int) Math.min(left, HEADER_BYTES);
            while (true) {
                Thrift.Reader reader = new Thrift.Reader(read(channel, position, length), 0);
                try {
                    return new PageHeader(reader.struct(), reader.position());
                } catch (ParquetFormatException e) {
                    if (!reader.ranOut() || length >= left || length >= maxPage) {
                        throw e;
                    }
                    length = (int) Math.min(Math.min(left, maxPage), (long) length * 8);
                }
            }
        }

        /** {@code n}, when that many more values fit in the row group and in what the columns may hold. */
        private int room(int n) throws IOException {
            if (n > count - decoded) {
                throw new ParquetFormatException("pages hold more values than the row group's " + count);
            }
            held.replace(values.length, n, "a page");
            return n;
        }

        private void page(Object[] page) {
            values = page;
            at = 0;
            decoded += page.length;
        }
    }

    /**
     * The values the columns of one reader hold decoded at once, their pages and dictionaries
     * together, within {@link ParquetLimits#maxValues()}.
     */
    private static final class Held {
        private final long max;
        private long values;

        Held(long max) {
            this.max = max;
        }

        /** Swaps {@code released} values held for {@code taken} new ones, if they fit; {@code what} names them. */
        void replace(long released, long taken, String what) throws ParquetFormatException {
            long next = values - released + taken;
            if (next > max) {
                throw new ParquetFormatException(what + " of " + taken + " values, which would hold " + next
                        + " values decoded at once over the columns read, over the limit of " + max
                        + " (see ParquetLimits)");
            }
            values = next;
        }
    }

    /** The fields of a page header, and its length in bytes. */
    private record PageHeader(Map<Integer, Object> fields, int length) {}

    private static Map<Integer, Object> required(Map<Integer, Object> header, String what) throws IOException {
        if (header == null) {
            throw new ParquetFormatException("a " + what + " page without its header");
        }
        return header;
    }

    /** The {@code n} values of a data page, {@code null} where {@code levels} (when there are) say so. */
    private static Object[] values(
            int n, int[] levels, Stored stored, int encoding, byte[] data, int from, int to, Object[] dictionary)
            throws IOException {
        int present = n;
        if (levels != null) {
            present = 0;
            for (int level : levels) {
                if (level > 1) {
                    throw new ParquetFormatException("a definition level of " + level + " in a flat column");
                }
                present += level;
            }
        }
        Object[] decoded = switch (encoding) {
            case Footer.ENCODING_PLAIN -> Plain.decode(stored, data, from, to, present);
            case Footer.ENCODING_PLAIN_DICTIONARY, Footer.ENCODING_RLE_DICTIONARY -> {
                if (dictionary == null) {
                    throw new ParquetFormatException("a dictionary-encoded page without dictionary");
                }
                int[] indexes = new int[present];
                if (present > 0) {
                    int width = data[from] & 0xFF;
                    if (width > 32) {
                        throw new ParquetFormatException("dictionary indexes of " + width + " bits");
                    }
                    if (width > 0) {
                        Rle.decode(data, from + 1, to, width, present, indexes);
                    }
                }
                Object[] values = new Object[present];
                for (int i = 0; i < present; i++) {
                    if (indexes[i] < 0 || indexes[i] >= dictionary.length) {
                        throw new ParquetFormatException("dictionary index " + indexes[i] + " of " + dictionary.length);
                    }
                    values[i] = dictionary[indexes[i]];
                }
                yield values;
            }
            case Footer.ENCODING_RLE -> {
                if (stored.type() != ParquetType.BOOLEAN) {
                    throw new IOException("RLE-encoded " + stored.type() + " values are not supported");
                }
                int length = littleEndian(data, from);
                int[] bits = new int[present];
                Rle.decode(data, from + 4, from + 4 + length, 1, present, bits);
                Object[] values = new Object[present];
                for (int i = 0; i < present; i++) {
                    values[i] = bits[i] != 0;
                }
                yield values;
            }
            default -> throw new IOException("encoding " + encoding + " (a delta encoding?) is not supported");
        };
        if (levels == null) {
            return decoded;
        }
        Object[] values = new Object[n];
        int next = 0;
        for (int i = 0; i < n; i++) {
            values[i] = levels[i] != 0 ? decoded[next++] : null;
        }
        return values;
    }

    private static int littleEndian(byte[] data, int at) throws IOException {
        if (at + 4 > data.length) {
            throw new ParquetFormatException("a page cut short");
        }
        int length = ByteBuffer.wrap(data, at, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        if (length < 0 || at + 4 + length > data.length) {
            throw new ParquetFormatException("levels of " + length + " bytes past the end of the page");
        }
        return length;
    }

    private static byte[] read(SeekableByteChannel channel, long at, int length) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(length);
        channel.position(at);
        while (buffer.hasRemaining()) {
            if (channel.read(buffer) < 0) {
                throw new ParquetFormatException(
                        "The file ends at " + (at + buffer.position()) + ", before " + (at + length));
            }
        }
        return buffer.array();
    }
}
