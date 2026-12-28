package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.sql.SqlType;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.util.List;

/**
 * An aggregate function over one field of the rows of a group. Each row gives a state, states are merged by two on
 * the members, and the last one gives the result. A null value counts for nothing: the state without any value is
 * {@code null}, 0 for a count.
 *
 * <p>States travel between members as Legio values. A sum of exact numbers is exact whatever its size on the way:
 * only the result must fit its type.
 *
 * @param field    the field of the row, -1 for the {@code COUNT(*)} that has none
 * @param argument how values of the field are compared or added
 * @param result   the type of the result
 */
public record Aggregate(Function function, int field, SqlType.Kind argument, SqlType result) implements Serializable {

    /** The aggregate functions. */
    public enum Function {
        COUNT,
        SUM,
        AVG,
        MIN,
        MAX
    }

    /** The state of a group without any row. */
    Object none() {
        return function == Function.COUNT ? 0L : null;
    }

    Object state(Object[] row) {
        Object value = field < 0 ? Boolean.TRUE : row[field];
        if (value == null) {
            return none();
        }
        return switch (function) {
            case COUNT -> 1L;
            case SUM, MIN, MAX -> value;
            case AVG -> List.of(value, 1L);
        };
    }

    Object merge(Object a, Object b) {
        if (a == null || b == null) {
            return a == null ? b : a;
        }
        return switch (function) {
            case COUNT -> Math.addExact((Long) a, (Long) b);
            case SUM -> add((Number) a, (Number) b);
            case AVG -> {
                List<?> x = (List<?>) a;
                List<?> y = (List<?>) b;
                yield List.of(
                        add((Number) x.get(0), (Number) y.get(0)), Math.addExact((Long) x.get(1), (Long) y.get(1)));
            }
            case MIN -> Values.compare(argument, a, b) <= 0 ? a : b;
            case MAX -> Values.compare(argument, a, b) >= 0 ? a : b;
        };
    }

    /**
     * @throws ArithmeticException when the result does not fit its type
     */
    Object result(Object state) {
        if (state == null) {
            return null;
        }
        return switch (function) {
            case COUNT -> state;
            case MIN, MAX -> Values.canonical(result, state);
            case SUM ->
                switch (result.kind()) {
                    case DOUBLE -> state;
                    case BIGINT ->
                        state instanceof BigInteger big ? big.longValueExact() : ((Number) state).longValue();
                    default -> Values.fit(decimal(state).setScale(result.scale()), result.precision());
                };
            case AVG -> {
                List<?> average = (List<?>) state;
                long count = (Long) average.get(1);
                yield result.kind() == SqlType.Kind.DOUBLE
                        ? (Object) (((Number) average.get(0)).doubleValue() / count)
                        : decimal(average.get(0))
                                .divide(BigDecimal.valueOf(count), result.scale(), RoundingMode.HALF_UP);
            }
        };
    }

    private Number add(Number a, Number b) {
        if (argument == SqlType.Kind.DOUBLE) {
            double sum = a.doubleValue() + b.doubleValue();
            if (Double.isInfinite(sum) && Double.isFinite(a.doubleValue()) && Double.isFinite(b.doubleValue())) {
                throw new ArithmeticException("double overflow");
            }
            return sum;
        }
        if (argument == SqlType.Kind.DECIMAL) {
            return ((BigDecimal) a).add((BigDecimal) b);
        }
        if (a instanceof BigInteger || b instanceof BigInteger) {
            return integer(a).add(integer(b));
        }
        long x = a.longValue();
        long y = b.longValue();
        long sum = x + y;
        boolean overflow = ((x ^ sum) & (y ^ sum)) < 0;
        return overflow ? integer(a).add(integer(b)) : (Number) sum;
    }

    private static BigInteger integer(Number n) {
        return n instanceof BigInteger big ? big : BigInteger.valueOf(n.longValue());
    }

    private static BigDecimal decimal(Object number) {
        return number instanceof BigInteger big ? new BigDecimal(big) : Expr.exact(number);
    }
}
