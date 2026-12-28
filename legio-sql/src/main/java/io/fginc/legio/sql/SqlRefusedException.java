package io.fginc.legio.sql;

import java.util.OptionalInt;

/**
 * A query that will not run: a syntax error, an unknown name, types that do not go together, SQL this
 * module does not execute, or a file that does not hold what its table declares. Also a table whose files
 * do not give a {@linkplain LegioSql#withTable(String, io.fginc.legio.dataset.parquet.ParquetSource) schema}. Thrown
 * before any task starts; the message names the construct or the column and, when known, its place.
 */
public final class SqlRefusedException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    /** From 1, or 0 when not known. */
    private final int line;

    private final int column;

    /// Refuses a query or a table.
    ///
    /// @param message what is refused, and where
    public SqlRefusedException(String message) {
        this(message, 0, 0, null);
    }

    /// Refuses a query or a table after an error.
    ///
    /// @param message what is refused, and where
    /// @param cause the error met while reading the query or its tables
    public SqlRefusedException(String message, Throwable cause) {
        this(message, 0, 0, cause);
    }

    /// Refuses a query at some place of its text.
    ///
    /// @param message what is refused, and where
    /// @param line line of the query, from 1, or 0 when it is not known
    /// @param column column in this line, from 1, or 0 when it is not known
    /// @param cause the error met while reading the query, or `null`
    public SqlRefusedException(String message, int line, int column, Throwable cause) {
        super(message, cause);
        this.line = line;
        this.column = column;
    }

    /// The line of the query where the refused part starts.
    ///
    /// @return the line, from 1, or empty when it is not known
    public OptionalInt line() {
        return line > 0 ? OptionalInt.of(line) : OptionalInt.empty();
    }

    /// The column where the refused part starts, in its [#line()].
    ///
    /// @return the column, from 1, or empty when it is not known
    public OptionalInt column() {
        return line > 0 && column > 0 ? OptionalInt.of(column) : OptionalInt.empty();
    }
}
