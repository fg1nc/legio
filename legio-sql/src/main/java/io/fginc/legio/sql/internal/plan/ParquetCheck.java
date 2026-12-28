package io.fginc.legio.sql.internal.plan;

import io.fginc.legio.dataset.parquet.ParquetFile;
import io.fginc.legio.dataset.parquet.ParquetSchema;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.dataset.parquet.ParquetType;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlRefusedException;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import io.fginc.legio.sql.internal.exec.CheckedParquet;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Reads the schema of a Parquet table in its files, and compares the files of a table with its declared columns.
 * The reader gives a timestamp or an unsigned integer as the raw number of the file, so a query on it would answer
 * wrongly without any error.
 */
public final class ParquetCheck {

    private static final String CHOOSE = "choose the others with ParquetSource.columns(...)";

    private ParquetCheck() {}

    /**
     * The columns of the files of {@code source}, or those it selects, with the types all the files give them.
     *
     * @param table name of the table, for messages
     * @throws SqlRefusedException when the files do not give one schema
     */
    public static SqlSchema schema(String table, ParquetSource source) {
        if (source.columns() != null && source.columns().isEmpty()) {
            throw new SqlRefusedException("Table " + table + " has no column: its ParquetSource selects none");
        }
        try {
            // By file, so that a file without any row group counts too.
            List<ParquetSource.Part> files =
                    new ParquetSource(source.location(), false, source.limits(), source.columns()).splits();
            if (files.isEmpty()) {
                throw new SqlRefusedException(
                        "Table " + table + " has no file to read its columns from: " + source.location());
            }
            Map<String, String> unsupported = new LinkedHashMap<>();
            List<List<SqlColumn>> found = new ArrayList<>();
            for (ParquetSource.Part part : files) {
                try (ParquetFile file = ParquetFile.open(Path.of(URI.create(part.path())), source.limits())) {
                    found.add(columns(table, source.columns(), part.path(), file, unsupported));
                }
            }
            if (!unsupported.isEmpty()) {
                throw new SqlRefusedException(
                        "Table " + table + " has columns SQL does not support yet: " + unsupported + "; " + CHOOSE);
            }
            for (int i = 0; i < found.size(); i++) {
                refuseSameNames(table, found.get(i), files.get(i).path());
            }
            for (int i = 1; i < found.size(); i++) {
                refuseOtherColumns(
                        table,
                        found.get(0),
                        files.get(0).path(),
                        found.get(i),
                        files.get(i).path());
            }
            return new SqlSchema(found.get(0));
        } catch (IOException e) {
            throw unreadable(table, e);
        }
    }

    /** The columns of a file, or those {@code selected}; the ones without SQL type go to {@code unsupported}. */
    private static List<SqlColumn> columns(
            String table, List<String> selected, String path, ParquetFile file, Map<String, String> unsupported) {
        List<ParquetSchema.Column> read = new ArrayList<>();
        if (selected == null) {
            read.addAll(file.schema().columns());
            file.unreadColumns().forEach(unsupported::putIfAbsent);
        } else {
            for (String name : selected) {
                ParquetSchema.Column column = find(file.schema(), name);
                String nested = column == null ? nested(file, name) : null;
                if (column != null) {
                    read.add(column);
                } else if (nested != null) {
                    unsupported.putIfAbsent(name, nested);
                } else {
                    throw new SqlRefusedException("Table " + table + " selects column '" + name
                            + "', which a file does not have (" + path + ")");
                }
            }
        }
        List<SqlColumn> columns = new ArrayList<>();
        for (ParquetSchema.Column column : read) {
            SqlType type = type(column);
            String annotation = file.annotation(column.name()).orElse(null);
            if (annotation != null || type == null) {
                unsupported.putIfAbsent(column.name(), annotation != null ? annotation : describe(column));
            } else if (column.name().isBlank()) {
                unsupported.putIfAbsent(column.name(), "a blank name");
            } else {
                columns.add(new SqlColumn(column.name(), type));
            }
        }
        return columns;
    }

    /** The type of all the values of a column, or null when SQL has none. */
    private static SqlType type(ParquetSchema.Column column) {
        return switch (column.type()) {
            case BOOLEAN -> SqlType.BOOLEAN;
            case INT32 -> SqlType.INTEGER;
            case INT64 -> SqlType.BIGINT;
            case FLOAT, DOUBLE -> SqlType.DOUBLE;
            case STRING -> SqlType.VARCHAR;
            case DATE -> SqlType.DATE;
            case DECIMAL ->
                column.precision() <= SqlType.MAX_PRECISION
                        ? SqlType.decimal(column.precision(), column.scale())
                        : null;
            case BINARY -> null;
        };
    }

    private static void refuseSameNames(String table, List<SqlColumn> columns, String path) {
        Map<String, String> names = new HashMap<>();
        for (SqlColumn column : columns) {
            String same = names.put(column.name().toLowerCase(Locale.ROOT), column.name());
            if (same != null) {
                throw new SqlRefusedException("Table " + table + " has columns '" + same + "' and '" + column.name()
                        + "', and queries do not tell names apart by their case (" + path
                        + "); choose one with ParquetSource.columns(...)");
            }
        }
    }

    private static void refuseOtherColumns(
            String table, List<SqlColumn> first, String firstPath, List<SqlColumn> other, String otherPath) {
        Map<String, SqlColumn> left = new LinkedHashMap<>();
        for (SqlColumn column : other) {
            left.put(column.name().toLowerCase(Locale.ROOT), column);
        }
        for (SqlColumn column : first) {
            SqlColumn same = left.remove(column.name().toLowerCase(Locale.ROOT));
            if (same == null) {
                throw missing(table, column, firstPath, otherPath);
            }
            if (!same.type().equals(column.type())) {
                throw new SqlRefusedException("Column '" + column.name() + "' of table " + table + " is "
                        + column.type() + " in " + firstPath + " and " + same.type() + " in " + otherPath + "; "
                        + CHOOSE);
            }
        }
        for (SqlColumn column : left.values()) {
            throw missing(table, column, otherPath, firstPath);
        }
    }

    private static SqlRefusedException missing(String table, SqlColumn column, String in, String notIn) {
        return new SqlRefusedException("Column '" + column.name() + "' of table " + table + " is in " + in
                + " but not in " + notIn + "; " + CHOOSE);
    }

    private static SqlRefusedException unreadable(String table, IOException e) {
        return new SqlRefusedException("Cannot read the files of table " + table + ": " + e.getMessage(), e);
    }

    /** {@code source}, limited to the files found now, all of which hold what {@code table} declares. */
    static CheckedParquet check(Table table, ParquetSource source) {
        try {
            List<ParquetSource.Part> parts = source.splits();
            Set<String> seen = new HashSet<>();
            long rows = 0;
            for (ParquetSource.Part part : parts) {
                if (seen.add(part.path())) {
                    try (ParquetFile file = ParquetFile.open(Path.of(URI.create(part.path())), source.limits())) {
                        check(table, part.path(), file);
                        rows += file.rows();
                    }
                }
            }
            return new CheckedParquet(source, parts, rows);
        } catch (IOException e) {
            throw unreadable(table.name(), e);
        }
    }

    private static void check(Table table, String path, ParquetFile file) {
        for (SqlColumn declared : table.schema().columns()) {
            ParquetSchema.Column found = find(file.schema(), declared.name());
            if (found == null) {
                String nested = nested(file, declared.name());
                if (nested != null) {
                    throw refused(table, declared, path, "the file holds a " + nested + ", which is not supported yet");
                }
                throw refused(table, declared, path, "the file has no such column");
            }
            String annotation = file.annotation(found.name()).orElse(null);
            if (annotation != null) {
                throw refused(table, declared, path, "the file holds " + annotation + ", which is not supported yet");
            }
            if (!holds(declared.type(), found)) {
                throw refused(table, declared, path, "the file holds " + describe(found));
            }
        }
    }

    /** What a column the reader leaves out holds, such as {@code LIST}, or null when it leaves out none of this name. */
    private static String nested(ParquetFile file, String name) {
        for (Map.Entry<String, String> unread : file.unreadColumns().entrySet()) {
            if (unread.getKey().equalsIgnoreCase(name)) {
                return unread.getValue();
            }
        }
        return null;
    }

    private static String describe(ParquetSchema.Column column) {
        return column.type() == ParquetType.DECIMAL
                ? "DECIMAL(" + column.precision() + ", " + column.scale() + ")"
                : column.type().toString();
    }

    /** As {@link io.fginc.legio.dataset.api.Row#indexOf}: the exact name first, then ignoring case. */
    private static ParquetSchema.Column find(ParquetSchema schema, String name) {
        ParquetSchema.Column other = null;
        for (ParquetSchema.Column column : schema.columns()) {
            if (column.name().equals(name)) {
                return column;
            }
            if (other == null && column.name().equalsIgnoreCase(name)) {
                other = column;
            }
        }
        return other;
    }

    /** Whether every value of the column is one of {@code declared}, unrounded. */
    private static boolean holds(SqlType declared, ParquetSchema.Column column) {
        ParquetType found = column.type();
        return switch (declared.kind()) {
            case BOOLEAN -> found == ParquetType.BOOLEAN;
            case INTEGER -> found == ParquetType.INT32;
            case BIGINT -> found == ParquetType.INT32 || found == ParquetType.INT64;
            case DOUBLE -> found == ParquetType.FLOAT || found == ParquetType.DOUBLE;
            case VARCHAR -> found == ParquetType.STRING;
            case DECIMAL ->
                found == ParquetType.DECIMAL
                        && column.scale() <= declared.scale()
                        && column.precision() - column.scale() <= declared.precision() - declared.scale();
            case DATE -> found == ParquetType.DATE;
        };
    }

    private static SqlRefusedException refused(Table table, SqlColumn column, String path, String why) {
        return new SqlRefusedException("Column '" + column.name() + "' of table " + table.name() + " is declared "
                + column.type() + ", but " + why + " (" + path + ")");
    }
}
