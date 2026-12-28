package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;

/** Reads the values of a map, which may hold anything. */
public record MapReader(RowReader rows) implements Dataset.Function<Object, Object[]> {

    @Override
    public Object[] apply(Object value) {
        if (value instanceof Row row) return rows.apply(row);
        throw new IllegalStateException("The map of table " + rows.table() + " holds a "
                + value.getClass().getName() + ", not only " + Row.class.getName());
    }
}
