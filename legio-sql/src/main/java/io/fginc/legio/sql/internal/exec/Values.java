package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.sql.SqlType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.time.LocalDate;

/** How values are read from rows, compared and computed, by type. */
final class Values {

    private Values() {}

    /**
     * {@code value} of a row in the class a column of type {@code type} has in results.
     *
     * @throws ArithmeticException when it does not fit
     * @throws ClassCastException when it is of another nature
     */
    static Object read(SqlType type, Object value) {
        if (value == null) {
            return null;
        }
        return switch (type.kind()) {
            case BOOLEAN -> (Boolean) value;
            case INTEGER -> value instanceof Integer i ? i : integral(value).intValueExact();
            case BIGINT -> value instanceof Long l ? l : integral(value).longValueExact();
            case DOUBLE -> value instanceof Float f ? (Double) f.doubleValue() : (Double) value;
            case DECIMAL -> {
                BigDecimal d = value instanceof BigDecimal b ? b : new BigDecimal(integral(value));
                yield fit(d.setScale(type.scale(), RoundingMode.UNNECESSARY), type.precision());
            }
            case VARCHAR -> (String) value;
            case DATE -> (LocalDate) value;
        };
    }

    private static BigInteger integral(Object value) {
        return switch (value) {
            case BigInteger i -> i;
            case BigDecimal d -> d.toBigIntegerExact();
            case Long n -> BigInteger.valueOf(n);
            case Integer n -> BigInteger.valueOf(n);
            case Short n -> BigInteger.valueOf(n);
            case Byte n -> BigInteger.valueOf(n);
            default -> throw new ClassCastException("not an exact number");
        };
    }

    static BigDecimal fit(BigDecimal d, int precision) {
        if (d.precision() > precision) {
            throw new ArithmeticException("more than " + precision + " digits");
        }
        return d;
    }

    /** The order of two values that are not null, compared as {@code as}. */
    static int compare(SqlType.Kind as, Object a, Object b) {
        return switch (as) {
            case BOOLEAN -> ((Boolean) a).compareTo((Boolean) b);
            case INTEGER, BIGINT -> Long.compare(((Number) a).longValue(), ((Number) b).longValue());
            case DOUBLE -> compare(((Number) a).doubleValue(), ((Number) b).doubleValue());
            case DECIMAL -> Expr.exact(a).compareTo(Expr.exact(b));
            case VARCHAR -> compare((String) a, (String) b);
            case DATE -> ((LocalDate) a).compareTo((LocalDate) b);
        };
    }

    /** Both zeros are equal; {@code NaN} equals itself and comes after every other number. */
    private static int compare(double a, double b) {
        return a < b ? -1 : a > b ? 1 : a == b ? 0 : Double.compare(a, b);
    }

    /** By code point, which is not the order of {@link String#compareTo} beyond U+FFFF. */
    private static int compare(String a, String b) {
        int length = Math.min(a.length(), b.length());
        for (int i = 0; i < length; i++) {
            char x = a.charAt(i);
            char y = b.charAt(i);
            if (x != y) {
                boolean high = Character.isSurrogate(x);
                return high == Character.isSurrogate(y) ? Character.compare(x, y) : high ? 1 : -1;
            }
        }
        return Integer.compare(a.length(), b.length());
    }

    static Number compute(Expr.Operation op, SqlType.Kind as, Number a, Number b) {
        // Tested first: the exception the JVM throws by itself may lose its message once this code is compiled.
        if (op == Expr.Operation.DIVIDE && b.doubleValue() == 0) {
            throw new ArithmeticException("/ by zero");
        }
        return switch (as) {
            case INTEGER ->
                switch (op) {
                    case ADD -> Math.addExact(a.intValue(), b.intValue());
                    case SUBTRACT -> Math.subtractExact(a.intValue(), b.intValue());
                    case MULTIPLY -> Math.multiplyExact(a.intValue(), b.intValue());
                    case DIVIDE -> Math.divideExact(a.intValue(), b.intValue());
                };
            case BIGINT ->
                switch (op) {
                    case ADD -> Math.addExact(a.longValue(), b.longValue());
                    case SUBTRACT -> Math.subtractExact(a.longValue(), b.longValue());
                    case MULTIPLY -> Math.multiplyExact(a.longValue(), b.longValue());
                    case DIVIDE -> Math.divideExact(a.longValue(), b.longValue());
                };
            case DOUBLE ->
                switch (op) {
                    case ADD -> a.doubleValue() + b.doubleValue();
                    case SUBTRACT -> a.doubleValue() - b.doubleValue();
                    case MULTIPLY -> a.doubleValue() * b.doubleValue();
                    case DIVIDE -> a.doubleValue() / b.doubleValue();
                };
            case DECIMAL -> {
                BigDecimal x = Expr.exact(a);
                BigDecimal y = Expr.exact(b);
                yield fit(
                        switch (op) {
                            case ADD -> x.add(y);
                            case SUBTRACT -> x.subtract(y);
                            case MULTIPLY -> x.multiply(y);
                            case DIVIDE -> throw new IllegalStateException("Quotient divides decimals");
                        },
                        SqlType.MAX_PRECISION);
            }
            case BOOLEAN, VARCHAR, DATE -> throw new IllegalStateException("No arithmetic on " + as);
        };
    }

    static BigDecimal divide(Object a, Object b, int scale) {
        BigDecimal divisor = Expr.exact(b);
        if (divisor.signum() == 0) {
            throw new ArithmeticException("/ by zero");
        }
        return fit(Expr.exact(a).divide(divisor, scale, RoundingMode.HALF_UP), SqlType.MAX_PRECISION);
    }

    /** {@code value} of {@code type}, written one way for all the equal ones: one zero, one {@code NaN}, one scale. */
    static Object canonical(SqlType type, Object value) {
        return value instanceof Double d ? d == 0 ? 0d : d.isNaN() ? Double.NaN : d : widen(type, value);
    }

    /** {@code value} in {@code to}, a type the planner knows to be wider. */
    static Object widen(SqlType to, Object value) {
        return switch (to.kind()) {
            case BIGINT -> ((Number) value).longValue();
            case DOUBLE -> ((Number) value).doubleValue();
            case DECIMAL -> Expr.exact(value).setScale(to.scale(), RoundingMode.UNNECESSARY);
            case BOOLEAN, INTEGER, VARCHAR, DATE -> value;
        };
    }
}
