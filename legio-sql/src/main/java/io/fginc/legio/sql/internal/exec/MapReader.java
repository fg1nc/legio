package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import java.util.List;
import java.util.Map;

/** Reads the values of a map, which may hold anything. */
public record MapReader(RowReader rows) implements Dataset.Function<Object, Object[]> {

    @Override
    public Object[] apply(Object value) {
        if (value instanceof Row row) return rows.apply(row);
        throw new IllegalStateException("The map of table " + rows.table() + " holds a "
                + value.getClass().getName() + ", not only " + Row.class.getName());
    }

    /** Project both sides through the same SQL type checks as a declared Row. */
    public record Entries(RowReader rows) implements Dataset.Function<Map.Entry<Object, Object>, Object[]> {
        @Override
        public Object[] apply(Map.Entry<Object, Object> entry) {
            List<String> names = rows.columns().stream().map(SqlColumn::name).toList();
            return rows.apply(Row.of(names, entry.getKey(), entry.getValue()));
        }
    }
}
