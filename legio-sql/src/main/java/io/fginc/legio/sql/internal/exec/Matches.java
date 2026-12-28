package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.dataset.api.Dataset;

/** Keeps the rows whose condition is true: neither false nor unknown. */
public record Matches(Expr condition) implements Dataset.Predicate<Object[]> {

    @Override
    public boolean test(Object[] row) {
        return Boolean.TRUE.equals(condition.eval(row));
    }
}
