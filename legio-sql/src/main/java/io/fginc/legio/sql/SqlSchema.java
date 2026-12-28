package io.fginc.legio.sql;

import java.io.Serializable;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * The columns a table offers to queries, in the order of {@code SELECT *}, or those of a
 * {@linkplain SqlDataset#schema result}. The rows of a table may hold others, which stay out of reach.
 *
 * <pre>{@code
 * SqlSchema sales = SqlSchema.of(
 *         new SqlColumn("id", SqlType.BIGINT),
 *         new SqlColumn("city", SqlType.VARCHAR),
 *         new SqlColumn("amount", SqlType.decimal(12, 2)));
 * }</pre>
 *
 * @param columns at least one; names differ by more than their case
 */
public record SqlSchema(List<SqlColumn> columns) implements Serializable {

    /// Declares these columns, in order.
    ///
    /// @param columns at least one; names differ by more than their case
    public SqlSchema {
        columns = List.copyOf(columns);
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("A schema has at least one column");
        }
        Set<String> names = new HashSet<>();
        for (SqlColumn column : columns) {
            if (!names.add(column.name().toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException(
                        "Column '" + column.name() + "' twice: queries do not tell names apart by their case");
            }
        }
    }

    /// These columns, in order.
    ///
    /// @param columns at least one; names differ by more than their case
    /// @return the schema
    public static SqlSchema of(SqlColumn... columns) {
        return new SqlSchema(List.of(columns));
    }
}
