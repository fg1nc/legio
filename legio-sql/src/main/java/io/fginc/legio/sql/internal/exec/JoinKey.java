package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.sql.SqlType;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * The values a row is joined by, as one key: equal keys exactly when every equality of the join is true. A row that can
 * match none, because one of its values is null or it fails {@code condition}, gets a key that no row of the other side
 * has.
 *
 * @param condition what a row must also pass to match, {@code null} for nothing. Must be safe on any row
 * @param side      0 or 1, different for both sides of the join
 */
public record JoinKey(List<Part> parts, Expr condition, int side) implements Dataset.Function<Object[], List<Object>> {

    /** One side of an equality, and the type both sides are compared as. */
    public record Part(Expr value, SqlType.Kind as) implements Serializable {}

    /** Drops the rows that can match none. */
    public record Matchable<V>() implements Dataset.BiPredicate<List<Object>, V> {
        @Override
        public boolean test(List<Object> key, V row) {
            return !(key.getFirst() instanceof List);
        }
    }

    @Override
    public List<Object> apply(Object[] row) {
        if (condition != null && !Boolean.TRUE.equals(condition.eval(row))) {
            return unmatched(row);
        }
        List<Object> key = new ArrayList<>(parts.size());
        for (Part part : parts) {
            Object value = part.value().eval(row);
            if (value == null) {
                return unmatched(row);
            }
            key.add(comparable(part.as(), value));
        }
        return key;
    }

    /**
     * A list in a list, which no value is. By a hash of the row, to spread these rows over the tasks; the same hash each
     * time a task runs again.
     */
    private List<Object> unmatched(Object[] row) {
        return List.of(List.of(side, Arrays.hashCode(row)));
    }

    /** Values equal as {@code as} in the same form: datasets compare keys by their bytes. */
    private static Object comparable(SqlType.Kind as, Object value) {
        return switch (as) {
            case INTEGER, BIGINT -> ((Number) value).longValue();
            case DECIMAL -> {
                BigDecimal exact = Expr.exact(value).stripTrailingZeros();
                yield exact.signum() == 0 ? BigDecimal.ZERO : exact;
            }
            case DOUBLE -> Values.canonical(SqlType.DOUBLE, ((Number) value).doubleValue());
            case BOOLEAN, VARCHAR, DATE -> value;
        };
    }
}
