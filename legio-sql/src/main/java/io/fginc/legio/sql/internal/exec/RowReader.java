package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import java.util.List;

/**
 * Turns the rows of a table into the values {@link Expr}s read: one per declared column, in the order of the
 * schema, {@code null} for those the query does not use. The unused ones are not looked at.
 *
 * @param table name of the table, for messages
 * @param used  indexes of the columns to read
 */
public record RowReader(String table, List<SqlColumn> columns, List<Integer> used)
        implements Dataset.Function<Row, Object[]> {

    @Override
    public Object[] apply(Row row) {
        Object[] values = new Object[columns.size()];
        for (int i : used) {
            SqlColumn column = columns.get(i);
            int at = row.indexOf(column.name());
            if (at < 0) {
                if (column.nullIfMissing()) continue;
                throw new IllegalStateException(
                        "A row of table " + table + " has no column '" + column.name() + "': " + row.columns());
            }
            Object value = row.get(at);
            try {
                values[i] = Values.read(column.type(), value);
            } catch (ArithmeticException | ClassCastException e) {
                // Without the value, which may be confidential.
                throw new IllegalStateException("Column '" + column.name() + "' of table " + table
                        + " is declared " + column.type() + ", but a row holds a "
                        + value.getClass().getName()
                        + (e instanceof ArithmeticException ? " that does not fit" : ""));
            }
        }
        return values;
    }
}
