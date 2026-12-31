package io.fginc.legio.workflow.yaml.internal;

import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.MathContext;
import java.util.List;

/// A formula already checked: its columns exist and its types agree. It follows SQL: an operation on null gives
/// null, and what cannot be computed, such as a division by zero, is an error.
public sealed interface Expr extends Serializable {
    /// {@return the value for this row: a [String], [Long], [Double], [BigDecimal], [Boolean],
    /// [java.time.LocalDate] or null}
    Object value(Row row);

    /// {@return the type of the value, or null for a bare `null`}
    Type type();

    record Field(int index, String name, Type type) implements Expr {
        @Override
        public Object value(Row row) {
            return row.get(index);
        }
    }

    record Constant(Type type, Serializable value) implements Expr {
        @Override
        public Object value(Row row) {
            return value;
        }
    }

    /// One comparison. Two numbers compare by value, as doubles if one of them is a double.
    record Compared(Filter.Op op, Expr left, Expr right) implements Expr {
        @Override
        public Object value(Row row) {
            Object a = left.value(row);
            Object b = right.value(row);
            return a == null || b == null ? null : op.holds(compare(a, b));
        }

        @Override
        public Type type() {
            return Type.BOOLEAN;
        }
    }

    static int compare(Object a, Object b) {
        if (a instanceof Number x && b instanceof Number y && (a instanceof Double || b instanceof Double)) {
            double left = x.doubleValue();
            double right = y.doubleValue();
            return left == right ? 0 : Double.compare(left, right);
        }
        return Filter.compare(a, b);
    }

    /// `and` when `all`, else `or`.
    record Logic(boolean all, List<Expr> parts) implements Expr {
        public Logic {
            parts = List.copyOf(parts);
        }

        @Override
        public Object value(Row row) {
            boolean unknown = false;
            for (var part : parts) {
                var value = (Boolean) part.value(row);
                if (value == null) unknown = true;
                else if (value != all) return value;
            }
            return unknown ? null : all;
        }

        @Override
        public Type type() {
            return Type.BOOLEAN;
        }
    }

    record Not(Expr part) implements Expr {
        @Override
        public Object value(Row row) {
            var value = (Boolean) part.value(row);
            return value == null ? null : !value;
        }

        @Override
        public Type type() {
            return Type.BOOLEAN;
        }
    }

    record IsNull(Expr part) implements Expr {
        @Override
        public Object value(Row row) {
            return part.value(row) == null;
        }

        @Override
        public Type type() {
            return Type.BOOLEAN;
        }
    }

    /// `like`: `%` stands for any text and `_` for one character.
    record Like(Expr text, Expr pattern) implements Expr {
        @Override
        public Object value(Row row) {
            var a = (String) text.value(row);
            var b = (String) pattern.value(row);
            if (a == null || b == null) return null;
            return matches(a.codePoints().toArray(), b.codePoints().toArray());
        }

        /// In a time bounded by the product of the lengths, whatever the pattern.
        private static boolean matches(int[] text, int[] pattern) {
            int t = 0;
            int p = 0;
            int star = -1;
            int from = 0;
            while (t < text.length) {
                if (p < pattern.length && pattern[p] == '%') {
                    star = p++;
                    from = t;
                } else if (p < pattern.length && (pattern[p] == '_' || pattern[p] == text[t])) {
                    p++;
                    t++;
                } else if (star >= 0) {
                    p = star + 1;
                    t = ++from;
                } else {
                    return false;
                }
            }
            while (p < pattern.length && pattern[p] == '%') p++;
            return p == pattern.length;
        }

        @Override
        public Type type() {
            return Type.BOOLEAN;
        }
    }

    /// `+`, `-`, `*`, `/` or `%`. Two longs give a long, except that a division gives a double.
    record Arithmetic(char op, Expr left, Expr right, Type type) implements Expr {
        @Override
        public Object value(Row row) {
            var a = (Number) left.value(row);
            var b = (Number) right.value(row);
            if (a == null || b == null) return null;
            if ((op == '/' || op == '%') && b.doubleValue() == 0) throw new ArithmeticException("Division by zero");
            return switch (type) {
                case LONG -> whole(a.longValue(), b.longValue());
                case DECIMAL -> exact(decimal(a), decimal(b));
                default -> approximate(a.doubleValue(), b.doubleValue());
            };
        }

        private long whole(long a, long b) {
            return switch (op) {
                case '+' -> Math.addExact(a, b);
                case '-' -> Math.subtractExact(a, b);
                case '*' -> Math.multiplyExact(a, b);
                default -> a % b;
            };
        }

        private BigDecimal exact(BigDecimal a, BigDecimal b) {
            return switch (op) {
                case '+' -> a.add(b, MathContext.DECIMAL128);
                case '-' -> a.subtract(b, MathContext.DECIMAL128);
                case '*' -> a.multiply(b, MathContext.DECIMAL128);
                case '/' -> a.divide(b, MathContext.DECIMAL128);
                default -> a.remainder(b);
            };
        }

        private double approximate(double a, double b) {
            return switch (op) {
                case '+' -> a + b;
                case '-' -> a - b;
                case '*' -> a * b;
                case '/' -> a / b;
                default -> a % b;
            };
        }
    }

    /// The value in another type, see [#converts].
    ///
    /// @param name column shown when a value cannot be converted
    /// @param lenient whether such a value gives null instead of an error
    record Cast(Expr part, String name, Type type, boolean lenient) implements Expr {
        /// {@return whether some values of the first type have an equivalent in the other}
        public static boolean converts(Type from, Type to) {
            return from == to || from == Type.STRING || to == Type.STRING || from.numeric() && to.numeric();
        }

        @Override
        public Object value(Row row) {
            Object value = part.value(row);
            if (value == null || part.type() == type) return value;
            try {
                return converted(value);
            } catch (RuntimeException impossible) {
                if (lenient) return null;
                throw new IllegalArgumentException("column " + name + ": '" + value + "' is not a " + type);
            }
        }

        /// Never loses digits in silence: 2.5 is not a long.
        private Object converted(Object value) {
            if (type == Type.STRING)
                return value instanceof BigDecimal number ? number.toPlainString() : value.toString();
            if (value instanceof String text) return type.parse(text);
            return switch (type) {
                case DOUBLE -> ((Number) value).doubleValue();
                case DECIMAL -> value instanceof Double real ? BigDecimal.valueOf(real) : decimal((Number) value);
                default ->
                    (value instanceof Double real ? BigDecimal.valueOf(real) : (BigDecimal) value).longValueExact();
            };
        }
    }

    /// The value, or another one when it is null.
    record Filled(Expr part, Constant otherwise) implements Expr {
        @Override
        public Object value(Row row) {
            Object value = part.value(row);
            return value == null ? otherwise.value() : value;
        }

        @Override
        public Type type() {
            return part.type();
        }
    }

    static BigDecimal decimal(Number number) {
        return number instanceof BigDecimal exact ? exact : BigDecimal.valueOf(number.longValue());
    }
}
