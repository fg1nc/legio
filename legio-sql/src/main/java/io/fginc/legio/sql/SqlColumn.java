package io.fginc.legio.sql;

import java.io.Serializable;
import java.util.Objects;

/**
 * A column of a table or of a result.
 *
 * @param name its name in the rows; queries write it in any case, between double quotes when it is not a
 *             plain identifier
 * @param type what its values are
 */
public record SqlColumn(String name, SqlType type) implements Serializable {

    /// Declares a column.
    ///
    /// @param name name of the column in the rows
    /// @param type what its values are
    public SqlColumn {
        Objects.requireNonNull(type, "type");
        if (name.isBlank()) {
            throw new IllegalArgumentException("A column needs a name");
        }
    }
}
