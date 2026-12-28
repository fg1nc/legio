package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.sql.SqlType;
import java.util.ArrayList;
import java.util.List;

/**
 * The values a row is grouped by, as one key. Datasets compare keys by their bytes and refuse a null one: a list may
 * hold nulls, which make one group, and equal values are written the same way.
 */
public record GroupKey(List<Part> parts) implements Dataset.Function<Object[], List<Object>> {

    /** A field of the row and its type. */
    public record Part(int field, SqlType type) implements java.io.Serializable {}

    /** The one key of a query without {@code GROUP BY}. */
    public record All() implements Dataset.Function<List<Object>, List<Object>> {
        @Override
        public List<Object> apply(List<Object> state) {
            return List.of();
        }
    }

    /** A state already computed. */
    public record State() implements Dataset.Function<List<Object>, List<Object>> {
        @Override
        public List<Object> apply(List<Object> state) {
            return state;
        }
    }

    @Override
    public List<Object> apply(Object[] row) {
        List<Object> key = new ArrayList<>(parts.size());
        for (Part part : parts) {
            Object value = row[part.field()];
            key.add(value == null ? null : Values.canonical(part.type(), value));
        }
        return key;
    }
}
