package io.fginc.legio.dataset.parquet;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.files.PartFiles;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parquet files read as a dataset of {@link Row}s: one partition per file of a directory (its
 * visible files ending with {@code .parquet}), or per row group with {@link #byRowGroup()}.
 *
 * <pre>{@code
 * Dataset<Row> sales = datasets.read(ParquetSource.of("/data/sales"))
 *     .where(Filter.ge("amount", 100.0));
 * }</pre>
 *
 * <p>See {@link ParquetFile} for the files it reads. Rows lack the nested and repeated columns of the files,
 * and selecting or filtering on one fails: {@link ParquetFile#unreadColumns} names them. Like the files of a CSV source, the location
 * must name the same files on every member: a shared disk, or a {@code legio:} URI.
 *
 * <p><b>Filters.</b> The source accepts every {@link Filter}: it skips the row groups whose
 * statistics (each column's minimum, maximum and number of nulls) show that no row passes, then
 * tests each row of the others.
 *
 * <p><b>Columns.</b> {@link #columns} keeps only some columns in the rows: the others are not read
 * from the files, except those a filter reads, decoded to test it and then dropped. Rows are
 * decoded a page at a time (see {@link ParquetFile}).
 *
 * <pre>{@code
 * Optional<Double> total = datasets.read(ParquetSource.of("/data/sales").columns("amount"))
 *     .map(row -> (Double) row.get("amount"))
 *     .reduce(Double::sum);
 * }</pre>
 *
 * <p><b>Untrusted files.</b> Each file is read within {@link #limits}: a malformed file, or one over
 * the limits, fails its task with a {@link ParquetFormatException} (and the job with it), never the
 * member that reads it.
 *
 * @param location   a file or a directory: a path, or a URI such as {@code legio:/tree/dir}
 * @param rowGroups  whether each row group is a partition, rather than each file
 * @param limits     how much a file may make a member decode
 * @param columns    the columns of the rows, in this order, or {@code null} for all those of each file
 */
public record ParquetSource(String location, boolean rowGroups, ParquetLimits limits, List<String> columns)
        implements DataSource<Row, ParquetSource.Part> {

    private static final Logger LOG = LoggerFactory.getLogger(ParquetSource.class);
    private static final String EXTENSION = ".parquet";

    /// Configures Parquet input and the decoding limits applied by each reading member.
    ///
    /// @param location a file or a directory: a path, or a URI such as `legio:/tree/dir`
    /// @param rowGroups whether each row group is a partition, rather than each file
    /// @param limits how much a file may make a member decode
    /// @param columns the columns of the rows, in this order, or `null` for all those of each file
    public ParquetSource {
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(limits, "limits");
        columns = columns == null ? null : List.copyOf(columns);
    }

    /// The Parquet files at `location`, a partition per file.
    ///
    /// @param location file location accessible to all executing members
    /// @return a source for files at the requested location
    public static ParquetSource of(String location) {
        return new ParquetSource(location, false, ParquetLimits.DEFAULT, null);
    }

    /// {@return the same source, a partition per row group: more, smaller partitions; lists them by
    /// reading every footer}
    public ParquetSource byRowGroup() {
        return new ParquetSource(location, true, limits, columns);
    }

    /// The same source, reading its files within `limits`.
    ///
    /// @param limits per-page limits on decoded values and bytes
    /// @return a source with the specified decoding limits
    public ParquetSource limits(ParquetLimits limits) {
        return new ParquetSource(location, rowGroups, limits, columns);
    }

    /// The same source, whose rows hold only `columns`, in this order: the files' other columns are not
    /// read. A file without one of them fails its task. For an empty array the rows are empty, as many as
    /// the files hold: the smallest column is read to count them.
    ///
    /// @param columns column definitions or names in the required order
    /// @return a source using the selected columns
    public ParquetSource columns(String... columns) {
        return new ParquetSource(location, rowGroups, limits, List.of(columns));
    }

    /**
     * A file to read: all its row groups, or only one.
     *
     * @param rowGroup -1 for all of them
     */
    public record Part(String path, int rowGroup) implements DataSource.Split {}

    @Override
    public Set<Capability> requirements() {
        return ParquetCapability.required(location);
    }

    @Override
    public Set<Capability> localRequirements() {
        return requirements();
    }

    @Override
    public List<Part> splits() throws IOException {
        List<Part> parts = new ArrayList<>();
        for (Path file : PartFiles.files(PartFiles.path(location), EXTENSION)) {
            String uri = file.toUri().toString();
            if (!rowGroups) {
                parts.add(new Part(uri, -1));
                continue;
            }
            try (ParquetFile parquet = ParquetFile.open(file, limits)) {
                for (int g = 0; g < parquet.rowGroups(); g++) {
                    parts.add(new Part(uri, g));
                }
            }
        }
        return parts;
    }

    @Override
    public Iterator<Row> read(Part part, Filter filter, TaskContext task) throws IOException {
        ParquetFile file = ParquetFile.open(PartFiles.path(part.path()), limits);
        List<Integer> groups = new ArrayList<>();
        int skipped = 0;
        int first = part.rowGroup() < 0 ? 0 : part.rowGroup();
        int last = part.rowGroup() < 0 ? file.rowGroups() : part.rowGroup() + 1;
        try {
            for (int g = first; g < last; g++) {
                if (file.mightMatch(g, filter)) {
                    groups.add(g);
                } else {
                    skipped++;
                }
            }
        } catch (RuntimeException e) {
            file.close();
            throw e;
        }
        LOG.debug(
                "Reading on {}: {} row groups, {} skipped by their statistics", task.member(), groups.size(), skipped);
        return new Rows(file, groups.iterator(), columns, filter);
    }

    @Override
    public boolean accepts(Filter filter) {
        return true;
    }

    @Override
    public String describe() {
        return "parquet '" + location + "'"
                + (columns == null ? "" : columns.isEmpty() ? ", no column" : ", columns " + columns);
    }

    /** The rows of some row groups of a file that pass the filter; closes the file. */
    private static final class Rows implements Iterator<Row>, AutoCloseable {
        private final ParquetFile file;
        private final Iterator<Integer> groups;
        private final List<String> columns;
        private final Filter filter;
        private Iterator<Row> current = List.<Row>of().iterator();
        private boolean closed;

        Rows(ParquetFile file, Iterator<Integer> groups, List<String> columns, Filter filter) {
            this.file = file;
            this.groups = groups;
            this.columns = columns;
            this.filter = filter;
        }

        @Override
        public boolean hasNext() {
            while (!current.hasNext()) {
                if (!groups.hasNext()) {
                    try {
                        close();
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                    return false;
                }
                current = columns != null && columns.isEmpty() && filter == null
                        ? file.emptyRows(groups.next())
                        : file.rows(groups.next(), columns, filter);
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

        @Override
        public void close() throws IOException {
            if (!closed) {
                closed = true;
                file.close();
            }
        }
    }
}
