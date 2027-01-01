package io.fginc.legio.dataset.csv;

import de.siegmar.fastcsv.writer.CsvWriter;
import de.siegmar.fastcsv.writer.LineDelimiter;
import de.siegmar.fastcsv.writer.QuoteStrategy;
import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.files.PartFiles;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A dataset of {@link Row}s written as CSV files, one per partition: {@code part-00000.csv},
 * {@code part-00001.csv}... in a directory, then a {@code _SUCCESS} file once every partition
 * is written. Files are UTF-8, lines end with {@code \n}.
 *
 * <pre>{@code
 * long written = sales.write(CsvSink.to("/data/out"));
 * }</pre>
 *
 * <p>Each file starts with a line of column names (those of its first row) unless
 * {@link #header(boolean) header(false)}; every row of a partition should have the same columns. A
 * {@code null} is an empty field, the empty string a quoted one ({@code ""}): {@link CsvSource}
 * reads them back as they were. A field holding the delimiter, a quote or a line break is quoted.
 *
 * <p><b>Once per partition.</b> A partition is written to a hidden temporary file, then renamed to
 * the hidden file of the partition in this write only if no other attempt did it first. The files
 * show under their names at the commit, once every partition is written: a late task of an earlier
 * write never takes a partition of this one, and a write whose caller left shows no file. The
 * directory must show no file of an earlier write, unless {@link #overwriting()}; it must be the same
 * on every member: a shared disk, or a {@code legio:} URI.
 *
 * <p><b>Once per export.</b> The sink is {@linkplain #repeatable() repeatable}: an export
 * {@linkplain io.fginc.legio.dataset.api.Dataset#write(String, DataSink) run again with its id} after a
 * stop, even between two files shown, completes the directory; once {@code _SUCCESS} is there, it
 * changes nothing. The same id with another number of partitions, or in the other file format, is
 * refused; other rows are not detected. {@code _SUCCESS} is a text file that names the export and the
 * 1000 before it in this directory: keep it as long as one of them may run again. An export refused
 * because another one finished in the directory first stays refused, even {@link #overwriting()}.
 *
 * @param location  the directory: a path, or a URI such as {@code legio:/tree/dir}
 * @param delimiter between fields, {@code ,} by default
 * @param header    whether each file starts with the column names
 * @param overwrite whether to replace the files of an earlier write in the directory, see {@link #overwriting()}
 * @param escapeFormulas whether to prefix potential spreadsheet formulas, see {@link #forSpreadsheet()}
 */
public record CsvSink(String location, char delimiter, boolean header, boolean overwrite, boolean escapeFormulas)
        implements DataSink<Row> {

    private static final Logger LOG = LoggerFactory.getLogger(CsvSink.class);
    private static final String EXTENSION = ".csv";

    /** Quotes what CSV requires, the empty string (a null is an empty field), and text with spaces around it. */
    private static final QuoteStrategy QUOTES = new QuoteStrategy() {
        @Override
        public boolean quoteEmpty(int line, int field) {
            return true;
        }

        @Override
        public boolean quoteValue(int line, int field, String value) {
            return !value.equals(value.strip());
        }
    };

    // A user-defined Number may return arbitrary text from toString().
    private static final Set<Class<?>> NUMERIC_TYPES = Set.of(
            Byte.class,
            Short.class,
            Integer.class,
            Long.class,
            Float.class,
            Double.class,
            BigInteger.class,
            BigDecimal.class);

    /// Standard CSV, preserving text exactly as supplied.
    ///
    /// @param location the directory: a path, or a URI such as `legio:/tree/dir`
    /// @param delimiter between fields, `,` by default
    /// @param header whether each file starts with the column names
    /// @param overwrite whether to replace the files of an earlier write in the directory, see [#overwriting()]
    public CsvSink(String location, char delimiter, boolean header, boolean overwrite) {
        this(location, delimiter, header, overwrite, false);
    }

    /// Configures CSV output and the format used to encode rows.
    ///
    /// @param location the directory: a path, or a URI such as `legio:/tree/dir`
    /// @param delimiter between fields, `,` by default
    /// @param header whether each file starts with the column names
    /// @param overwrite whether to replace the files of an earlier write in the directory, see [#overwriting()]
    /// @param escapeFormulas whether to prefix potential spreadsheet formulas, see [#forSpreadsheet()]
    public CsvSink {
        Objects.requireNonNull(location, "location");
    }

    /// CSV files in directory `location`, comma-separated, with a header line.
    ///
    /// @param location file location accessible to all executing members
    /// @return a sink writing to the selected location
    public static CsvSink to(String location) {
        return new CsvSink(location, ',', true, false);
    }

    /// The same sink, fields separated by `delimiter`.
    ///
    /// @param delimiter character separating adjacent fields
    /// @return a copy using this field separator
    public CsvSink delimiter(char delimiter) {
        return new CsvSink(location, delimiter, header, overwrite, escapeFormulas);
    }

    /// The same sink, writing a line of column names first, or not.
    ///
    /// @param header whether the first record contains column names
    /// @return a copy with the new header policy
    public CsvSink header(boolean header) {
        return new CsvSink(location, delimiter, header, overwrite, escapeFormulas);
    }

    /// The same sink, replacing the files of an earlier write in the directory. They stay, with their
    /// `_SUCCESS`, until every new partition is written: a write that fails before its commit changes nothing.
    /// The commit then removes them and shows the new files, without `_SUCCESS` in between.
    ///
    /// @return a sink that replaces an earlier write
    public CsvSink overwriting() {
        return new CsvSink(location, delimiter, header, true, escapeFormulas);
    }

    /// Prefix potential spreadsheet formulas with an apostrophe in both headers and values. Standard Java
    /// numeric values keep their sign. The apostrophe becomes part of the CSV data; use this only for
    /// presentation and check how the target spreadsheet imports text.
    ///
    /// @return a copy with spreadsheet formula escaping enabled
    public CsvSink forSpreadsheet() {
        return new CsvSink(location, delimiter, header, overwrite, true);
    }

    @Override
    public Set<Capability> requirements() {
        return CsvCapability.required(location);
    }

    @Override
    public Set<Capability> localRequirements() {
        return requirements();
    }

    /// {@return `true`: a write run again with its id goes on from the files of the directory}
    @Override
    public boolean repeatable() {
        return true;
    }

    @Override
    public void prepare(String writeId, int partitions) throws IOException {
        PartFiles.prepare(PartFiles.path(location), writeId, partitions, EXTENSION, overwrite);
    }

    @Override
    public void write(String writeId, int partition, Iterator<? extends Row> rows, TaskContext task)
            throws IOException {
        Path directory = PartFiles.path(location);
        Path target = PartFiles.written(directory, writeId, partition, EXTENSION);
        if (PartFiles.isWritten(directory, writeId, partition, EXTENSION)) {
            LOG.debug("Output already written by an earlier attempt");
            return;
        }
        Path temporary = PartFiles.temporary(directory, writeId, partition, EXTENSION);
        long count = 0;
        try (CsvWriter out = CsvWriter.builder()
                .fieldSeparator(delimiter)
                .lineDelimiter(LineDelimiter.LF)
                .quoteStrategy(QUOTES)
                .build(Files.newBufferedWriter(temporary, StandardCharsets.UTF_8))) {
            List<String> columns = null;
            while (rows.hasNext()) {
                Row row = rows.next();
                if (columns == null) {
                    columns = row.columns();
                    if (header) {
                        out.writeRecord(fields(columns));
                    }
                }
                out.writeRecord(fields(row.values()));
                count++;
            }
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(temporary);
            throw e;
        }
        if (PartFiles.commit(temporary, target)) {
            LOG.debug("Wrote {} rows on {}", count, task.member());
        } else {
            LOG.debug("Output was written by another attempt first");
        }
    }

    @Override
    public void commit(String writeId, int partitions) throws IOException {
        PartFiles.finish(PartFiles.path(location), writeId, partitions, EXTENSION);
        LOG.info("Wrote {} partitions to {}", partitions, location);
    }

    private List<String> fields(List<?> values) {
        List<String> fields = new ArrayList<>(values.size());
        for (Object value : values) {
            String text = value == null ? null : value.toString();
            if (text != null && escapeFormulas && !NUMERIC_TYPES.contains(value.getClass()) && needsPrefix(text)) {
                text = "'" + text;
            }
            fields.add(text);
        }
        return fields;
    }

    private static boolean needsPrefix(String text) {
        for (int i = 0; i < text.length(); ) {
            int c = text.codePointAt(i);
            if (Character.isISOControl(c) || Character.getType(c) == Character.FORMAT) {
                return true;
            }
            if (!Character.isSpaceChar(c)) {
                // Some importers also recognize full-width formula characters.
                return "=+-@＝＋－＠".indexOf(c) >= 0;
            }
            i += Character.charCount(c);
        }
        return false;
    }
}
