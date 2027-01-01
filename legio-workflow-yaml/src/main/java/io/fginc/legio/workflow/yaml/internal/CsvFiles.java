package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.csv.CsvSource;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

/// The columns a step declares, read from a CSV file or from those of a directory. Only the path under
/// [Folder] travels: each member finds the files in its own directory.
///
/// @param header whether the first line names the columns. Without it, `columns` are those of the files, in order
/// @param multiline see [CsvSource#multiline]
public record CsvFiles(String path, char delimiter, boolean header, boolean multiline, List<Column> columns)
        implements DataSource<Row, CsvFiles.Part> {
    public CsvFiles {
        columns = List.copyOf(columns);
    }

    /// See [CsvSource.FileSplit].
    ///
    /// @param path under [Folder]
    public record Part(String path, long from, long to) implements DataSource.Split {}

    private CsvSource source(String path) throws IOException {
        var source = CsvSource.of(Folder.resolve(path).toUri().toString())
                .delimiter(delimiter)
                .header(header)
                .multiline(multiline);
        if (!header) source = source.columns(columns.stream().map(Column::name).toArray(String[]::new));
        for (var column : columns)
            source = source.type(column.name(), column.type().csv());
        return source;
    }

    @Override
    public Set<Capability> requirements() {
        return CsvSource.of(Folder.root().toUri().toString()).requirements();
    }

    @Override
    public Set<Capability> localRequirements() {
        return requirements();
    }

    @Override
    public List<Part> splits() throws IOException {
        var root = Folder.root();
        var parts = new ArrayList<Part>();
        for (var split : source(path).splits()) {
            String file = root.relativize(Path.of(URI.create(split.path()))).toString();
            parts.add(new Part(file, split.from(), split.to()));
        }
        if (parts.isEmpty()) throw new IOException("No .csv file in " + path);
        return parts;
    }

    @Override
    public Iterator<Row> read(Part part, Filter filter, TaskContext task) throws IOException {
        var source = source(part.path());
        var split = new CsvSource.FileSplit(source.location(), part.from(), part.to());
        return new Rows(part.path(), source.read(split, null, task));
    }

    @Override
    public String describe() {
        return "csv '" + path + "'";
    }

    /// Keeps the declared columns, in their order.
    private final class Rows implements Iterator<Row>, AutoCloseable {
        private final String file;
        private final Iterator<Row> rows;
        private final List<String> names = columns.stream().map(Column::name).toList();
        private int[] places;

        Rows(String file, Iterator<Row> rows) {
            this.file = file;
            this.rows = rows;
        }

        @Override
        public boolean hasNext() {
            return rows.hasNext();
        }

        @Override
        public Row next() {
            var row = rows.next();
            if (places == null) places = places(row.columns());
            var values = new Object[places.length];
            for (int i = 0; i < places.length; i++) values[i] = row.get(places[i]);
            return Row.of(names, values);
        }

        private int[] places(List<String> given) {
            return names.stream()
                    .mapToInt(name -> {
                        int place = given.indexOf(name);
                        if (place >= 0) return place;
                        throw new IllegalArgumentException(
                                file + " has no column '" + name + "'. Its columns: " + String.join(", ", given));
                    })
                    .toArray();
        }

        @Override
        public void close() throws IOException {
            try {
                if (rows instanceof AutoCloseable open) open.close();
            } catch (IOException | RuntimeException failure) {
                throw failure;
            } catch (Exception failure) {
                throw new IOException(failure);
            }
        }
    }
}
