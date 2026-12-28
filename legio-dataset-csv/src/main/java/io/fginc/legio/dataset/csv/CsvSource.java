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
 * files ending with {@code .csv}), or one for a single file. Files are UTF-8.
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
 */
public record CsvSource(
        String location,
        char delimiter,
        boolean header,
        List<String> columns,
        Map<String, CsvType> types,
        int maxRecordChars)
        implements DataSource<Row, CsvSource.FileSplit> {

    /** The longest record by default, in characters: 16 Mi. */
    public static final int MAX_RECORD_CHARS = 1 << 24;

    private static final Logger LOG = LoggerFactory.getLogger(CsvSource.class);

    /// Configures CSV input and the rules used to parse records into rows.
    ///
    /// @param location a file or a directory: a path, or a URI such as `legio:/tree/dir`
    /// @param delimiter between fields, `,` by default
    /// @param header whether the first line names the columns
    /// @param columns the column names, replacing the header's when not empty
    /// @param types the type of the columns that are not text, by name
    /// @param maxRecordChars the longest record, in characters
    public CsvSource {
        Objects.requireNonNull(location, "location");
        columns = List.copyOf(columns);
        types = Map.copyOf(types);
        if (maxRecordChars <= 0) {
            throw new IllegalArgumentException("maxRecordChars must be positive");
        }
    }

    /// The CSV files at `location`, comma-separated, with a header, all columns text.
    ///
    /// @param location file location accessible to all executing members
    /// @return a source for files at the requested location
    public static CsvSource of(String location) {
        return new CsvSource(location, ',', true, List.of(), Map.of(), MAX_RECORD_CHARS);
    }

    /// The same source, fields separated by `delimiter`.
    ///
    /// @param delimiter character separating adjacent fields
    /// @return a copy using this field separator
    public CsvSource delimiter(char delimiter) {
        return new CsvSource(location, delimiter, header, columns, types, maxRecordChars);
    }

    /// The same source, whose files start, or not, with a line of column names.
    ///
    /// @param header whether the first record contains column names
    /// @return a copy with the new header policy
    public CsvSource header(boolean header) {
        return new CsvSource(location, delimiter, header, columns, types, maxRecordChars);
    }

    /// The same source, with these column names, in order.
    ///
    /// @param names column names in file order
    /// @return a source using the selected columns
    public CsvSource columns(String... names) {
        return new CsvSource(location, delimiter, header, Arrays.asList(names), types, maxRecordChars);
    }

    /// The same source, column `column` read as `type`.
    ///
    /// @param type data type of this column
    /// @param column column name to configure
    /// @return a source with the specified type conversion
    public CsvSource type(String column, CsvType type) {
        Map<String, CsvType> more = new LinkedHashMap<>(types);
        more.put(Objects.requireNonNull(column, "column"), Objects.requireNonNull(type, "type"));
        return new CsvSource(location, delimiter, header, columns, more, maxRecordChars);
    }

    /// The same source, failing on a record longer than `chars` characters.
    ///
    /// @param chars upper bound on the number of characters per record
    /// @return a source with the new record limit
    public CsvSource maxRecordChars(int chars) {
        return new CsvSource(location, delimiter, header, columns, types, chars);
    }

    /** One file to read. */
    public record FileSplit(String path) implements DataSource.Split {}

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
            splits.add(new FileSplit(file.toUri().toString()));
        }
        return splits;
    }

    @Override
    public Iterator<Row> read(FileSplit split, Filter filter, TaskContext task) throws IOException {
        Path file = PartFiles.path(split.path());
        BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8);
        try {
            CsvRecords records = new CsvRecords(reader, delimiter, maxRecordChars);
            CsvRecords.Fields first = null;
            if (header) {
                do {
                    first = records.next();
                } while (first != null && first.values().isEmpty());
            }
            LOG.debug("Reading CSV on {}", task.member());
            return new Rows(file, reader, records, first == null ? null : first.values(), filter);
        } catch (IOException | RuntimeException e) {
            reader.close();
            throw e;
        }
    }

    @Override
    public boolean accepts(Filter filter) {
        return true;
    }

    @Override
    public String describe() {
        return "csv '" + location + "'";
    }

    /** The rows of one file that pass the filter; closes the file. */
    private final class Rows implements Iterator<Row>, AutoCloseable {
        private final Path file;
        private final BufferedReader reader;
        private final CsvRecords records;
        private final Filter filter;
        private List<String> names;
        private CsvType[] typeOf;
        private Row next;

        Rows(Path file, BufferedReader reader, CsvRecords records, List<String> headerLine, Filter filter) {
            this.file = file;
            this.reader = reader;
            this.records = records;
            this.filter = filter;
            List<String> named = !columns.isEmpty() ? columns : headerLine;
            if (named != null) {
                List<String> clean = new ArrayList<>(named.size());
                for (int i = 0; i < named.size(); i++) {
                    String name = named.get(i);
                    clean.add(name == null || name.isBlank() ? "c" + i : name.strip());
                }
                name(clean);
            }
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
                        List<String> generated = new ArrayList<>();
                        for (int i = 0; i < fields.size(); i++) {
                            generated.add("c" + i);
                        }
                        name(generated);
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
                throw new UncheckedIOException("Cannot read " + file + ": " + e.getMessage(), e);
            }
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
                throw new IllegalArgumentException(
                        file + " line " + line + ": " + fields.size() + " fields for " + names.size() + " columns");
            }
            Object[] values = new Object[names.size()];
            for (int i = 0; i < fields.size(); i++) {
                String text = fields.get(i);
                try {
                    values[i] = text == null ? null : typeOf[i].parse(text);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException(
                            file + " line " + line + ", column " + names.get(i) + ": " + e.getMessage(), e);
                }
            }
            return new Row(names, Arrays.asList(values));
        }

        @Override
        public void close() throws IOException {
            reader.close();
        }
    }
}
