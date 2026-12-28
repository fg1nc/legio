package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.dataset.api.Dataset;
import java.util.List;

/** The values of the expressions, in order. */
public record Projection(List<Expr> expressions) implements Dataset.Function<Object[], Object[]> {

    @Override
    public Object[] apply(Object[] row) {
        Object[] values = new Object[expressions.size()];
        for (int i = 0; i < values.length; i++) {
            values[i] = expressions.get(i).eval(row);
        }
        return values;
    }
}
