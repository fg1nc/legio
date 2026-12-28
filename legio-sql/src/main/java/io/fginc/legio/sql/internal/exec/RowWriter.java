package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;
import java.util.Arrays;
import java.util.List;

/** Names the values of a result. */
public record RowWriter(List<String> columns) implements Dataset.Function<Object[], Row> {

    @Override
    public Row apply(Object[] values) {
        return new Row(columns, Arrays.asList(values));
    }
}
