package io.fginc.legio.sql.internal.plan;

import io.fginc.legio.sql.SqlType;
import io.fginc.legio.sql.internal.exec.Expr;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * The only keys of a map whose entries can pass a condition, so that the others are not read. The condition is tested
 * again on the entries read: there may be too many keys, never one too few.
 *
 * @param condition the part of the condition that gives the keys: the column of the key equal to a literal, or to one
 *                  of several
 * @param keys      the keys, in each Java class and form they may have in the map; none when no key can pass
 */
record MapKeys(Expr condition, List<Object> keys) {

    /**
     * The keys of a map whose key is the column at {@code column} of its rows, in the class that type has in results.
     *
     * @return {@code null} when the condition does not name them, or could fail on an entry that would not be read
     */
    static MapKeys ofRows(Expr condition, int column, SqlType type) {
        return of(condition, column, type, false);
    }

    /**
     * The keys of a map whose key, of any class, is read as the first column. An exact number has too many forms to
     * list, {@code 5}, {@code 5L} or {@code 5.00}: a numeric column gives {@code null}, unless it is a double.
     */
    static MapKeys ofEntries(Expr condition, SqlType type) {
        return switch (type.kind()) {
            case VARCHAR, DATE, DOUBLE -> of(condition, 0, type, true);
            case BOOLEAN, INTEGER, BIGINT, DECIMAL -> null;
        };
    }

    private static MapKeys of(Expr condition, int column, SqlType type, boolean anyClass) {
        if (condition == null || !Joins.safe(condition)) {
            return null;
        }
        MapKeys fewest = null;
        for (Expr part : Text.parts(condition)) {
            Set<Object> keys = new LinkedHashSet<>();
            if (equal(part, column, type, anyClass, keys)
                    && (fewest == null || keys.size() < fewest.keys().size())) {
                fewest = new MapKeys(part, List.copyOf(keys));
            }
        }
        return fewest;
    }

    /** Adds the keys {@code condition} accepts to {@code keys}; false when it can accept others. */
    private static boolean equal(Expr condition, int column, SqlType type, boolean anyClass, Set<Object> keys) {
        return switch (condition) {
            case Expr.Compare(var op, var as, Expr.Column(int i), Expr.Constant(Object value))
            when op == Expr.Comparison.EQ && i == column -> add(as, value, type, anyClass, keys);
            case Expr.Compare(var op, var as, Expr.Constant(Object value), Expr.Column(int i))
            when op == Expr.Comparison.EQ && i == column -> add(as, value, type, anyClass, keys);
            case Expr.Or(List<Expr> parts) -> parts.stream().allMatch(p -> equal(p, column, type, anyClass, keys));
            default -> false;
        };
    }

    private static boolean add(SqlType.Kind as, Object value, SqlType type, boolean anyClass, Set<Object> keys) {
        if (value == null) {
            return false; // equal to nothing, which the whole condition says better
        }
        switch (type.kind()) {
            case VARCHAR -> keys.add((String) value);
            case DATE -> keys.add((LocalDate) value);
            case DOUBLE -> {
                double number = ((Number) value).doubleValue();
                if (Double.isNaN(number)) {
                    return false; // equal to itself in any of its many forms
                }
                doubles(number, anyClass, keys);
            }
            case INTEGER, BIGINT, DECIMAL -> {
                if (as == SqlType.Kind.DOUBLE) {
                    return false; // several large integers are equal to the same double
                }
                keys.addAll(exact(Expr.exact(value), type));
            }
            case BOOLEAN -> {
                return false;
            }
        }
        return true;
    }

    /** Both zeros are equal in SQL, and a {@code Float} is read as the double it widens to. */
    private static void doubles(double value, boolean anyClass, Set<Object> keys) {
        for (double d : value == 0 ? new double[] {0d, -0d} : new double[] {value}) {
            keys.add(d);
            if (anyClass && (float) d == d) {
                keys.add((float) d);
            }
        }
    }

    /** {@code value} as a column of type {@code type} gives it; nothing when no value of this type is equal to it. */
    private static List<Object> exact(BigDecimal value, SqlType type) {
        List<Object> keys = new ArrayList<>(1);
        try {
            switch (type.kind()) {
                case INTEGER -> keys.add(value.intValueExact());
                case BIGINT -> keys.add(value.longValueExact());
                default -> keys.add(value.setScale(type.scale()));
            }
        } catch (ArithmeticException tooLargeOrPrecise) {
            return List.of();
        }
        return keys;
    }
}
