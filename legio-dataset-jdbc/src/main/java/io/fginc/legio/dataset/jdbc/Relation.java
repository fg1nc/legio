package io.fginc.legio.dataset.jdbc;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * What a source reads, as its database describes it: the columns, their types, and how to write their names.
 *
 * @param from    what follows {@code FROM}
 * @param columns in the order of {@code SELECT *}
 * @param product the name of the database
 * @param quote   what surrounds a name, {@code null} when the database quotes none
 */
record Relation(String from, List<Column> columns, String product, String quote) {

    /**
     * @param type     one of {@link java.sql.Types}
     * @param typeName the name the database gives the type
     */
    record Column(String name, int type, String typeName) {}

    static List<String> names(ResultSetMetaData meta) throws SQLException {
        String[] names = new String[meta.getColumnCount()];
        for (int i = 0; i < names.length; i++) {
            names[i] = meta.getColumnLabel(i + 1);
        }
        return List.of(names);
    }

    /** Asks the database, which reads no row for it. */
    static Relation of(Connection connection, String from) throws SQLException {
        List<Column> columns = new ArrayList<>();
        try (PreparedStatement none = connection.prepareStatement("SELECT * FROM " + from + " WHERE 1 = 0");
                ResultSet rows = none.executeQuery()) {
            ResultSetMetaData meta = rows.getMetaData();
            for (int i = 1; i <= meta.getColumnCount(); i++) {
                columns.add(new Column(meta.getColumnLabel(i), meta.getColumnType(i), meta.getColumnTypeName(i)));
            }
        }
        DatabaseMetaData database = connection.getMetaData();
        String quote = database.getIdentifierQuoteString();
        return new Relation(
                from,
                List.copyOf(columns),
                String.valueOf(database.getDatabaseProductName()),
                quote == null || quote.isBlank() ? null : quote);
    }

    /** The index of {@code name}, found as {@link io.fginc.legio.dataset.api.Row} finds it: the exact name, else ignoring case; or -1. */
    int index(String name) {
        int other = -1;
        for (int i = 0; i < columns.size(); i++) {
            String column = columns.get(i).name();
            if (column.equals(name)) {
                return i;
            }
            if (other < 0 && column.equalsIgnoreCase(name)) {
                other = i;
            }
        }
        return other;
    }

    /** The name of column {@code index} as a statement holds it, {@code null} when no text names it alone. */
    String reference(int index) {
        String name = columns.get(index).name();
        if (columns.stream().filter(c -> c.name().equals(name)).count() > 1) {
            return null;
        }
        if (quote == null) {
            return Sql.isName(name) ? name : null;
        }
        return quote + name.replace(quote, quote + quote) + quote;
    }
}
