package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.parquet.ParquetFile;
import io.fginc.legio.dataset.parquet.ParquetLimits;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.dataset.parquet.ParquetType;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/// The columns a step declares, read from a Parquet file or from those of a directory. The other columns are not
/// read. Only the path under [Folder] travels, as for [CsvFiles].
public record ParquetFiles(String path, List<Column> columns) implements DataSource<Row, ParquetFiles.Group> {
    public ParquetFiles {
        columns = List.copyOf(columns);
    }

    /// Rows that one task reads.
    ///
    /// @param path of the file, under [Folder]
    /// @param group place of the row group in the file
    public record Group(String path, int group) implements DataSource.Split {}

    @Override
    public Set<Capability> requirements() {
        return ParquetSource.of(Folder.root().toUri().toString()).requirements();
    }

    @Override
    public Set<Capability> localRequirements() {
        return requirements();
    }

    @Override
    public List<Group> splits() throws IOException {
        var root = Folder.root();
        var groups = new ArrayList<Group>();
        var files = ParquetSource.of(Folder.resolve(path).toUri().toString());
        for (var file : files.splits()) {
            var found = Path.of(URI.create(file.path()));
            String name = root.relativize(found).toString();
            // Every file, even without a row, so that a wrong column is always seen.
            try (var parquet = open(name)) {
                requireColumns(name, parquet);
                for (int group = 0; group < parquet.rowGroups(); group++) groups.add(new Group(name, group));
            }
        }
        if (files.splits().isEmpty()) throw new IOException("No .parquet file in " + path);
        return groups;
    }

    private static ParquetFile open(String path) throws IOException {
        return ParquetFile.open(Folder.resolve(path), ParquetLimits.DEFAULT);
    }

    private void requireColumns(String name, ParquetFile file) {
        for (var column : columns) {
            if (file.unreadColumns().containsKey(column.name())) {
                throw refused(name, column, file.unreadColumns().get(column.name()));
            }
            var held = file.schema().columns().stream()
                    .filter(one -> one.name().equals(column.name()))
                    .findFirst()
                    .orElseThrow(() ->
                            new IllegalArgumentException(name + " has no column '" + column.name() + "'. Its columns: "
                                    + String.join(", ", file.schema().names())));
            var annotation = file.annotation(column.name());
            if (annotation.isPresent()) throw refused(name, column, annotation.get());
            var type = type(held.type());
            if (type == column.type() || type == Type.LONG && column.type() == Type.DECIMAL) continue;
            if (type == null) throw refused(name, column, held.type().name());
            throw new IllegalArgumentException(name + ", column '" + column.name() + "' is a " + type + ", not a "
                    + column.type() + ": declare it so, then change it with Cast");
        }
    }

    private static IllegalArgumentException refused(String file, Column column, String kind) {
        return new IllegalArgumentException(file + ", column '" + column.name() + "' holds values of kind "
                + kind.toUpperCase(Locale.ROOT) + ", which a workflow file cannot read");
    }

    /// {@return the type that holds the values without losing anything, or null}
    private static Type type(ParquetType type) {
        return switch (type) {
            case BOOLEAN -> Type.BOOLEAN;
            case INT32, INT64 -> Type.LONG;
            case FLOAT, DOUBLE -> Type.DOUBLE;
            case STRING -> Type.STRING;
            case DATE -> Type.DATE;
            case DECIMAL -> Type.DECIMAL;
            case BINARY -> null;
        };
    }

    @Override
    public Iterator<Row> read(Group group, Filter filter, TaskContext task) throws IOException {
        var file = open(group.path());
        try {
            var names = columns.stream().map(Column::name).toList();
            return new Rows(file, file.rows(group.group(), names, null));
        } catch (RuntimeException failure) {
            file.close();
            throw failure;
        }
    }

    @Override
    public String describe() {
        return "parquet '" + path + "'";
    }

    private final class Rows implements Iterator<Row>, AutoCloseable {
        private final ParquetFile file;
        private final Iterator<Row> rows;

        Rows(ParquetFile file, Iterator<Row> rows) {
            this.file = file;
            this.rows = rows;
        }

        @Override
        public boolean hasNext() {
            if (rows.hasNext()) return true;
            try {
                close();
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            return false;
        }

        @Override
        public Row next() {
            var row = rows.next();
            var values = new Object[columns.size()];
            for (int i = 0; i < values.length; i++)
                values[i] = value(row.get(i), columns.get(i).type());
            return Row.of(row.columns(), values);
        }

        private static Object value(Object value, Type type) {
            return switch (value) {
                case Integer number when type == Type.DECIMAL -> BigDecimal.valueOf(number);
                case Long number when type == Type.DECIMAL -> BigDecimal.valueOf(number);
                case Integer number -> number.longValue();
                case Float number -> number.doubleValue();
                case null, default -> value;
            };
        }

        @Override
        public void close() throws IOException {
            file.close();
        }
    }
}
