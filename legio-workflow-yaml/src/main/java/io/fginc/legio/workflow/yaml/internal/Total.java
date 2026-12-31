package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.Row;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.Arrays;
import java.util.Locale;
import java.util.stream.Collectors;

/// One column computed over a group of rows. Nulls do not count: a group that has nothing else gives null, and 0
/// for [Function#COUNT].
///
/// @param column index of the column it reads
/// @param type type of that column
public record Total(Function function, int column, Type type) implements Serializable {
    public enum Function {
        SUM,
        MIN,
        MAX,
        MEAN,
        COUNT;

        /// {@return the function of this name in a file, or null}
        public static Function named(String name) {
            for (var function : values()) if (function.toString().equals(name)) return function;
            return null;
        }

        public static String names() {
            return Arrays.stream(values()).map(Function::toString).collect(Collectors.joining(", "));
        }

        /// {@return the type of the result, or null if this function does not take such a column}
        public Type result(Type column) {
            return switch (this) {
                case COUNT -> Type.LONG;
                case MIN, MAX -> column;
                case SUM -> column.numeric() ? column : null;
                case MEAN -> !column.numeric() ? null : column == Type.DECIMAL ? Type.DECIMAL : Type.DOUBLE;
            };
        }

        /// The name written in a file.
        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /// Sum and number of the values met so far.
    record Mean(Number sum, long count) implements Serializable {}

    Object start(Row row) {
        Object value = row.get(column);
        return switch (function) {
            case COUNT -> value == null ? 0L : 1L;
            case MEAN -> {
                if (value == null) yield null;
                yield new Mean(type == Type.DOUBLE ? (Double) value : Expr.decimal((Number) value), 1);
            }
            default -> value;
        };
    }

    Object merge(Object a, Object b) {
        if (a == null) return b;
        if (b == null) return a;
        return switch (function) {
            case COUNT, SUM -> add((Number) a, (Number) b);
            case MIN -> Expr.compare(a, b) <= 0 ? a : b;
            case MAX -> Expr.compare(a, b) >= 0 ? a : b;
            case MEAN -> {
                var x = (Mean) a;
                var y = (Mean) b;
                yield new Mean(add(x.sum(), y.sum()), x.count() + y.count());
            }
        };
    }

    private static Number add(Number a, Number b) {
        return switch (a) {
            case Double x -> x + b.doubleValue();
            case BigDecimal x -> x.add((BigDecimal) b);
            default -> Math.addExact(a.longValue(), b.longValue());
        };
    }

    Object finish(Object state) {
        if (!(state instanceof Mean(var sum, long count))) return state;
        if (sum instanceof Double total) return total / count;
        var total = (BigDecimal) sum;
        var number = BigDecimal.valueOf(count);
        if (type == Type.DECIMAL) return total.divide(number, Math.max(0, total.scale()) + 4, RoundingMode.HALF_UP);
        return total.divide(number, MathContext.DECIMAL128).doubleValue();
    }
}
