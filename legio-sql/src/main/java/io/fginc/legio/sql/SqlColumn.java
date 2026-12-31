package io.fginc.legio.sql;

import java.io.Serializable;
import java.util.Objects;

/**
 * A column of a table or of a result.
 *
 * @param name its name in the rows; queries write it in any case, between double quotes when it is not a
 *             plain identifier
 * @param type what its values are
 * @param nullIfMissing true for a column added after older rows were stored
 */
public record SqlColumn(String name, SqlType type, boolean nullIfMissing) implements Serializable {

    /// Declares a column that every row must contain, even if its value is null.
    ///
    /// @param name column name
    /// @param type SQL type
    public SqlColumn(String name, SqlType type) {
        this(name, type, false);
    }

    /// Declares a column.
    ///
    /// @param name name of the column in the rows
    /// @param type what its values are
    /// @param nullIfMissing whether older rows may omit this column
    public SqlColumn {
        Objects.requireNonNull(type, "type");
        if (name.isBlank()) {
            throw new IllegalArgumentException("A column needs a name");
        }
    }
}
