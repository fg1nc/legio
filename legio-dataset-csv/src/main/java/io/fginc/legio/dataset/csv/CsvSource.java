package io.fginc.legio.dataset.csv;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.files.PartFiles;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * CSV files read as a dataset of {@link Row}s: one partition per file of a directory (its visible
 * files ending with {@code .csv}), or one for a single file. Files are UTF-8. With
 * {@link #multiline(boolean) multiline(false)}, a large file makes several partitions.
 *
 * <pre>{@code
 * Dataset<Row> sales = datasets.read(CsvSource.of("/data/sales")
 *         .type("amount", CsvType.DOUBLE)
 *         .type("year", CsvType.INT))
 *     .where(Filter.ge("year", 2024));
 * }</pre>
 *
 * <p>The first line names the columns unless {@link #header(boolean) header(false)}; then
 * {@link #columns} names them, or they are {@code c0}, {@code c1}... as many as the first record has
 * fields. Every column is text unless {@link #type} says otherwise, by its name (a generated name
 * too); an empty field is {@code null}, a quoted empty field ({@code ""}) the empty string. A line
 * with fewer fields than columns gets {@code null}s; one with more fails the task, as does
 * text after a closing quote ({@code "a"b}). An empty line is
 * skipped, except with a single column: it is then a row whose value is {@code null}, as
 * {@link CsvSink} writes it. Without header nor {@link #columns}, the width is not known before the
 * first record: empty lines before it are skipped.
 *
 * <p><b>Untrusted files.</b> A record longer than {@code maxRecordChars} characters (16 Mi by
 * default) fails the task, instead of growing without end in memory. Symbolic links in a directory
 * are not read.
 *
 * <p><b>Where the files are.</b> Each member reads the files it is given: the location must name
 * the same files on every member, such as a shared disk or Legio's own file system (a {@code legio:}
 * URI, see {@code LegioFiles.fileSystem(member)}).
 *
 * <p><b>Filters.</b> The source accepts every {@link Filter}: it tests each row as it parses it,
 * before the row goes on.
 *
 * @param location  a file or a directory: a path, or a URI such as {@code legio:/tree/dir}
 * @param delimiter between fields, {@code ,} by default
 * @param header    whether the first line names the columns
 * @param columns   the column names, replacing the header's when not empty
 * @param types     the type of the columns that are not text, by name
 * @param maxRecordChars the longest record, in characters
 * @param multiline whether a field can hold a line break. Otherwise a large file is read in parts
 * @param partBytes size of these parts
 */
public record CsvSource(
        String location,
        char delimiter,
        boolean header,
        List<String> columns,
        Map<String, CsvType> types,
        int maxRecordChars,
        boolean multiline,
        long partBytes)
        implements DataSource<Row, CsvSource.FileSplit> {

    /** The longest record by default, in characters: 16 Mi. */
    public static final int MAX_RECORD_CHARS = 1 << 24;

    /** The size of a part by default, in bytes: 64 MiB. */
    public static final long PART_BYTES = 1L << 26;

    private static final Logger LOG = LoggerFactory.getLogger(CsvSource.class);

    /// Configures CSV input and the rules used to parse records into rows.
    ///
    /// @param location a file or a directory: a path, or a URI such as `legio:/tree/dir`
    /// @param delimiter between fields, `,` by default
    /// @param header whether the first line names the columns
    /// @param columns the column names, replacing the header's when not empty
    /// @param types the type of the columns that are not text, by name
    /// @param maxRecordChars the longest record, in characters
    /// @param multiline whether a field can hold a line break. Otherwise a large file is read in parts
    /// @param partBytes size of these parts
    public CsvSource {
        Objects.requireNonNull(location, "location");
        columns = List.copyOf(columns);
        types = Map.copyOf(types);
        if (maxRecordChars <= 0) {
            throw new IllegalArgumentException("maxRecordChars must be positive");
        }
        if (partBytes <= 0) {
            throw new IllegalArgumentException("partBytes must be positive");
        }
    }

    /// Reads each file as a single partition and allows line breaks inside quoted fields, as in 0.10.0.
    public CsvSource(
            String location,
            char delimiter,
            boolean header,
            List<String> columns,
            Map<String, CsvType> types,
            int maxRecordChars) {
        this(location, delimiter, header, columns, types, maxRecordChars, true, PART_BYTES);
    }

    /// The CSV files at `location`, comma-separated, with a header, all columns text.
    ///
    /// @param location file location accessible to all executing members
    /// @return a source for files at the requested location
    public static CsvSource of(String location) {
        return new CsvSource(location, ',', true, List.of(), Map.of(), MAX_RECORD_CHARS, true, PART_BYTES);
    }

    /// The same source, fields separated by `delimiter`.
    ///
    /// @param delimiter character separating adjacent fields
    /// @return a copy using this field separator
    public CsvSource delimiter(char delimiter) {
        return new CsvSource(location, delimiter, header, columns, types, maxRecordChars, multiline, partBytes);
    }

    /// The same source, whose files start, or not, with a line of column names.
    ///
    /// @param header whether the first record contains column names
    /// @return a copy with the new header policy
    public CsvSource header(boolean header) {
        return new CsvSource(location, delimiter, header, columns, types, maxRecordChars, multiline, partBytes);
    }

    /// The same source, with these column names, in order.
    ///
    /// @param names column names in file order
    /// @return a source using the selected columns
    public CsvSource columns(String... names) {
        return new CsvSource(
                location, delimiter, header, Arrays.asList(names), types, maxRecordChars, multiline, partBytes);
    }

    /// The same source, column `column` read as `type`.
    ///
    /// @param type data type of this column
    /// @param column column name to configure
    /// @return a source with the specified type conversion
    public CsvSource type(String column, CsvType type) {
        Map<String, CsvType> more = new LinkedHashMap<>(types);
        more.put(Objects.requireNonNull(column, "column"), Objects.requireNonNull(type, "type"));
        return new CsvSource(location, delimiter, header, columns, more, maxRecordChars, multiline, partBytes);
    }

    /// The same source, failing on a record longer than `chars` characters.
    ///
    /// @param chars upper bound on the number of characters per record
    /// @return a source with the new record limit
    public CsvSource maxRecordChars(int chars) {
        return new CsvSource(location, delimiter, header, columns, types, chars, multiline, partBytes);
    }

    /// The same source, whose fields can hold a line break between quotes, or not. By default they can, and one
    /// task reads each file, whatever its size. With `false`, several tasks share a file larger than
    /// [#partBytes()], and a field with a line break fails the job, whatever the size of the file. Until the task
    /// that finds it has failed, others can give wrong rows: keep a result only once the job has read everything.
    ///
    /// @param multiline whether a field can hold a line break
    /// @return a source with the new rule
    public CsvSource multiline(boolean multiline) {
        return new CsvSource(location, delimiter, header, columns, types, maxRecordChars, multiline, partBytes);
    }

    /// The same source, with parts of this size, for files where no field holds a line break.
    ///
    /// @param bytes size of a part. It then goes on to the end of its last line
    /// @return a source with the new size
    public CsvSource partBytes(long bytes) {
        return new CsvSource(location, delimiter, header, columns, types, maxRecordChars, multiline, bytes);
    }

    /// The lines of a file that start in a range of bytes.
    ///
    /// @param from first byte, included
    /// @param to last byte, excluded, or [Long#MAX_VALUE] for the end of the file
    public record FileSplit(String path, long from, long to) implements DataSource.Split {
        /// Reads the entire file.
        public FileSplit(String path) {
            this(path, 0, CsvPart.END);
        }
    }

    @Override
    public Set<Capability> requirements() {
        return CsvCapability.required(location);
    }

    @Override
    public Set<Capability> localRequirements() {
        return requirements();
    }

    @Override
    public List<FileSplit> splits() throws IOException {
        List<FileSplit> splits = new ArrayList<>();
        for (Path file : PartFiles.files(PartFiles.path(location), ".csv")) {
            var offsets = multiline ? List.of(0L) : CsvPart.offsets(file, partBytes);
            for (int i = 0; i < offsets.size(); i++) {
                long to = i + 1 < offsets.size() ? offsets.get(i + 1) : CsvPart.END;
                splits.add(new FileSplit(file.toUri().toString(), offsets.get(i), to));
            }
        }
        return splits;
    }

    @Override
    public Iterator<Row> read(FileSplit split, Filter filter, TaskContext task) throws IOException {
        Path file = PartFiles.path(split.path());
        // The first record of the file gives the names, or how many there are.
        List<String> first = split.from() > 0 ? first(file) : null;
        var lines = CsvPart.open(file, split.from(), split.to(), longest());
        try {
            CsvRecords records =
                    new CsvRecords(lines.reader(), delimiter, maxRecordChars, multiline, split.from() == 0);
            if (split.from() == 0 && header) {
                first = first(records);
            }
            LOG.debug("Reading CSV on {}", task.member());
            return new Rows(file, lines, records, first, filter);
        } catch (IOException | RuntimeException e) {
            lines.reader().close();
            throw e;
        }
    }

    /** The most bytes a record can take, with its quotes. */
    private long longest() {
        return 8L * maxRecordChars + 8;
    }

    private List<String> first(Path file) throws IOException {
        try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            return first(new CsvRecords(reader, delimiter, maxRecordChars, multiline, true));
        }
    }

    /** The first record that is not an empty line, {@code null} if there is none. */
    private static List<String> first(CsvRecords records) throws IOException {
        CsvRecords.Fields first;
        do {
            first = records.next();
        } while (first != null && first.values().isEmpty());
        return first == null ? null : first.values();
    }

    @Override
    public boolean accepts(Filter filter) {
        return true;
    }

    @Override
    public String describe() {
        return "csv '" + location + "'";
    }

    /** The rows of one split that pass the filter; closes the file. */
    private final class Rows implements Iterator<Row>, AutoCloseable {
        private final Path file;
        private final CsvPart.Lines lines;
        private final CsvRecords records;
        private final Filter filter;
        private List<String> names;
        private CsvType[] typeOf;
        private Row next;

        /** @param first the first record of the file, when it is known */
        Rows(Path file, CsvPart.Lines lines, CsvRecords records, List<String> first, Filter filter) {
            this.file = file;
            this.lines = lines;
            this.records = records;
            this.filter = filter;
            List<String> named = !columns.isEmpty() ? columns : first;
            if (named == first && first != null && !header) {
                name(generated(first.size()));
            } else if (named != null) {
                List<String> clean = new ArrayList<>(named.size());
                for (int i = 0; i < named.size(); i++) {
                    String name = named.get(i);
                    clean.add(name == null || name.isBlank() ? "c" + i : name.strip());
                }
                name(clean);
            }
        }

        private static List<String> generated(int width) {
            List<String> generated = new ArrayList<>();
            for (int i = 0; i < width; i++) {
                generated.add("c" + i);
            }
            return generated;
        }

        /** Sets the columns, and their types by name. */
        private void name(List<String> clean) {
            names = List.copyOf(clean);
            typeOf = new CsvType[names.size()];
            for (int i = 0; i < names.size(); i++) {
                typeOf[i] = types.getOrDefault(names.get(i), CsvType.STRING);
            }
        }

        @Override
        public boolean hasNext() {
            try {
                while (next == null) {
                    CsvRecords.Fields record = records.next();
                    if (record == null) {
                        close();
                        return false;
                    }
                    List<String> fields = record.values();
                    if (names == null) {
                        if (fields.isEmpty()) {
                            continue; // no column yet: an empty line before the first record
                        }
                        // No header and no names: c0, c1... from the first record's width.
                        name(generated(fields.size()));
                    }
                    if (fields.isEmpty() && names.size() != 1) {
                        continue; // an empty line: a single column's null, else nothing
                    }
                    Row row = row(fields, record.line());
                    if (filter == null || filter.test(row)) {
                        next = row;
                    }
                }
                return true;
            } catch (IOException e) {
                String place = lines.start() == 0 ? "" : " (counted from line " + before() + " of the file)";
                throw new UncheckedIOException("Cannot read " + file + ": " + e.getMessage() + place, e);
            }
        }

        /** The number of the first line of this split. */
        private long before() {
            try {
                return CsvPart.line(file, lines.start());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        /** Where a record is, and what else can be wrong with it when the file is read in parts. */
        private IllegalArgumentException wrong(long line, String message, Throwable cause) {
            boolean later = lines.start() > 0;
            return new IllegalArgumentException(
                    file + " line " + (later ? before() - 1 + line : line) + message
                            + (later ? ". If a field holds a line break before it, set multiline to true" : ""),
                    cause);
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

        private Row row(List<String> fields, long line) {
            if (fields.size() > names.size()) {
                throw wrong(line, ": " + fields.size() + " fields for " + names.size() + " columns", null);
            }
            Object[] values = new Object[names.size()];
            for (int i = 0; i < fields.size(); i++) {
                String text = fields.get(i);
                try {
                    values[i] = text == null ? null : typeOf[i].parse(text);
                } catch (IllegalArgumentException e) {
                    throw wrong(line, ", column " + names.get(i) + ": " + e.getMessage(), e);
                }
            }
            return new Row(names, Arrays.asList(values));
        }

        @Override
        public void close() throws IOException {
            lines.reader().close();
        }
    }
}
