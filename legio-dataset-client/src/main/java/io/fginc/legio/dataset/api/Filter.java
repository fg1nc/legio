package io.fginc.legio.dataset.api;

import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * A condition on the columns of a {@link Row}, written so that a {@link DataSource} can apply it
 * itself: a column compared to a constant or tested for {@code null}, combined with {@code and},
 * {@code or} and {@code not}.
 * {@link Dataset#where} gives the parts a source {@linkplain DataSource#accepts accepts} to the
 * source (a database turns them into SQL, a Parquet file skips the row groups whose statistics
 * rule them out), and runs the others as a plain filter.
 *
 * <pre>{@code
 * Filter recent = Filter.and(Filter.ge("year", 2024), Filter.not(Filter.eq("city", "Lyon")));
 * long count = datasets.read(source).where(recent).count();
 * }</pre>
 *
 * <p><b>Nulls.</b> Filters follow SQL's three-valued logic: a comparison with a {@code null} column
 * is unknown, {@code not} of unknown is unknown, and only rows for which the whole filter is true
 * pass. {@code not(gt("x", 3))} therefore keeps the rows where {@code x <= 3}, not those where
 * {@code x} is {@code null}: {@link #isNull} asks for those, and is never unknown.
 *
 * <p><b>Comparing values.</b> See {@link #compare(Object, Object)}: numbers by value whatever their
 * class, strings by code point, other values with their own order. Comparing values of different
 * kinds (a string column with a number) fails the job.
 */
public sealed interface Filter extends Serializable
        permits Filter.Compare, Filter.IsNull, Filter.And, Filter.Or, Filter.Not {

    /** How a {@link Compare} compares the column to its value. */
    enum Op {
        /** Tests whether the column is equal to the literal. */
        EQ("="),
        /** Tests whether the column is different from the literal. */
        NE("<>"),
        /** Tests whether the column is less than the literal. */
        LT("<"),
        /** Tests whether the column is less than or equal to the literal. */
        LE("<="),
        /** Tests whether the column is greater than the literal. */
        GT(">"),
        /** Tests whether the column is greater than or equal to the literal. */
        GE(">=");

        private final String symbol;

        Op(String symbol) {
            this.symbol = symbol;
        }

        /// As SQL writes it: `=`, `<>`, `<`, `<=`, `>`, `>=`.
        ///
        /// @return the SQL spelling of this comparison
        public String symbol() {
            return symbol;
        }

        /// {@return the operator true exactly when this one is false (for non-null values)}
        public Op negate() {
            return switch (this) {
                case EQ -> NE;
                case NE -> EQ;
                case LT -> GE;
                case LE -> GT;
                case GT -> LE;
                case GE -> LT;
            };
        }

        /// Whether `order`, the sign of a comparison of the column with the value, satisfies this
        /// operator.
        ///
        /// @param order signed comparison result for the column and the literal
        /// @return whether the comparison satisfies this operator
        public boolean holds(int order) {
            return switch (this) {
                case EQ -> order == 0;
                case NE -> order != 0;
                case LT -> order < 0;
                case LE -> order <= 0;
                case GT -> order > 0;
                case GE -> order >= 0;
            };
        }
    }

    /**
     * Column {@code column} compared to {@code value}.
     *
     * @param value never {@code null}: a {@link Number}, a {@link String}, a {@link Boolean} or
     *              another {@link Comparable}, {@link Serializable}
     */
    record Compare(String column, Op op, Object value) implements Filter {
        /// Builds a comparison against a non-null, comparable and serializable literal.
        ///
        /// @param column name of the column to test
        /// @param op comparison operator
        /// @param value never `null`: a [Number], a [String], a [Boolean] or another [Comparable],
        ///     [Serializable]
        public Compare {
            Objects.requireNonNull(column, "column");
            Objects.requireNonNull(op, "op");
            Objects.requireNonNull(value, "value: compare with null is never true; filter in code instead");
            if (!(value instanceof Comparable<?>) || !(value instanceof Serializable)) {
                throw new IllegalArgumentException("A filter value is Comparable and Serializable: "
                        + value.getClass().getName());
            }
        }

        @Override
        public Boolean evaluate(Row row) {
            Object actual = row.get(column);
            return actual == null ? null : op.holds(Filter.compare(actual, value));
        }

        @Override
        public String toString() {
            return column + " " + op.symbol() + " " + (value instanceof String s ? "'" + s + "'" : value);
        }
    }

    /**
     * Whether column {@code column} is {@code null}, or is not; never unknown.
     *
     * @param negated {@code true} for the rows whose column holds a value
     */
    record IsNull(String column, boolean negated) implements Filter {
        /// Builds a test for a missing value, or for a present one.
        ///
        /// @param column name of the column to test
        /// @param negated `true` for the rows whose column holds a value
        public IsNull {
            Objects.requireNonNull(column, "column");
        }

        @Override
        public Boolean evaluate(Row row) {
            return (row.get(column) == null) != negated;
        }

        @Override
        public String toString() {
            return column + (negated ? " is not null" : " is null");
        }
    }

    /** True when every filter is; at least two. */
    record And(List<Filter> filters) implements Filter {
        /// Copies the conditions that must all hold for a row to pass.
        ///
        /// @param filters conditions to combine
        public And {
            filters = List.copyOf(filters);
        }

        @Override
        public Boolean evaluate(Row row) {
            boolean unknown = false;
            for (Filter f : filters) {
                Boolean b = f.evaluate(row);
                if (b == null) {
                    unknown = true;
                } else if (!b) {
                    return false;
                }
            }
            return unknown ? null : true;
        }

        @Override
        public String toString() {
            return join(filters, " and ");
        }
    }

    /** True when any filter is; at least two. */
    record Or(List<Filter> filters) implements Filter {
        /// Copies the alternatives, any one of which can admit a row.
        ///
        /// @param filters conditions to combine
        public Or {
            filters = List.copyOf(filters);
        }

        @Override
        public Boolean evaluate(Row row) {
            boolean unknown = false;
            for (Filter f : filters) {
                Boolean b = f.evaluate(row);
                if (b == null) {
                    unknown = true;
                } else if (b) {
                    return true;
                }
            }
            return unknown ? null : false;
        }

        @Override
        public String toString() {
            return join(filters, " or ");
        }
    }

    /** True when {@code filter} is false; unknown when it is. */
    record Not(Filter filter) implements Filter {
        /// Wraps a condition to invert its truth value while preserving unknown results.
        ///
        /// @param filter condition to negate
        public Not {
            Objects.requireNonNull(filter, "filter");
        }

        @Override
        public Boolean evaluate(Row row) {
            Boolean b = filter.evaluate(row);
            return b == null ? null : !b;
        }

        @Override
        public String toString() {
            boolean single = filter instanceof Compare || filter instanceof IsNull;
            return "not " + (single ? filter.toString() : "(" + filter + ")");
        }
    }

    // --- building -----------------------------------------------------------------------------

    /// Selects rows whose non-null column is equal to `value`. Numeric values are compared across numeric
    /// types.
    ///
    /// @param column name of the column to test
    /// @param value non-null comparable literal used for the comparison
    /// @return a reusable row condition for [Dataset#where]
    static Filter eq(String column, Object value) {
        return new Compare(column, Op.EQ, value);
    }

    /// Selects rows whose non-null column is different from `value`. Numeric values are compared across
    /// numeric types.
    ///
    /// @param column name of the column to test
    /// @param value non-null comparable literal used for the comparison
    /// @return a reusable row condition for [Dataset#where]
    static Filter ne(String column, Object value) {
        return new Compare(column, Op.NE, value);
    }

    /// Selects rows whose non-null column is less than `value`. Numeric values are compared across numeric
    /// types.
    ///
    /// @param column name of the column to test
    /// @param value non-null comparable literal used for the comparison
    /// @return a reusable row condition for [Dataset#where]
    static Filter lt(String column, Object value) {
        return new Compare(column, Op.LT, value);
    }

    /// Selects rows whose non-null column is less than or equal to `value`. Numeric values are compared
    /// across numeric types.
    ///
    /// @param column name of the column to test
    /// @param value non-null comparable literal used for the comparison
    /// @return a reusable row condition for [Dataset#where]
    static Filter le(String column, Object value) {
        return new Compare(column, Op.LE, value);
    }

    /// Selects rows whose non-null column is greater than `value`. Numeric values are compared across
    /// numeric types.
    ///
    /// @param column name of the column to test
    /// @param value non-null comparable literal used for the comparison
    /// @return a reusable row condition for [Dataset#where]
    static Filter gt(String column, Object value) {
        return new Compare(column, Op.GT, value);
    }

    /// Selects rows whose non-null column is greater than or equal to `value`. Numeric values are compared
    /// across numeric types.
    ///
    /// ```java
    /// var adults = rows.where(Filter.ge("age", 18));
    /// ```
    ///
    /// @param column name of the column to test
    /// @param value non-null comparable literal used for the comparison
    /// @return a reusable row condition for [Dataset#where]
    static Filter ge(String column, Object value) {
        return new Compare(column, Op.GE, value);
    }

    /// Selects rows whose column is `null`.
    ///
    /// @param column name of the column to test
    /// @return a reusable row condition for [Dataset#where]
    static Filter isNull(String column) {
        return new IsNull(column, false);
    }

    /// Selects rows whose column holds a value.
    ///
    /// @param column name of the column to test
    /// @return a reusable row condition for [Dataset#where]
    static Filter isNotNull(String column) {
        return new IsNull(column, true);
    }

    /// All of `filters`; nested `and`s are flattened, a single filter is itself.
    ///
    /// @param filters conditions to combine
    /// @return a reusable row condition for [Dataset#where]
    static Filter and(Filter... filters) {
        return and(List.of(filters));
    }

    /// All of `filters`; nested `and`s are flattened, a single filter is itself.
    ///
    /// @param filters conditions to combine
    /// @return a reusable row condition for [Dataset#where]
    static Filter and(List<Filter> filters) {
        List<Filter> flat = new ArrayList<>();
        for (Filter f : filters) {
            flat.addAll(Objects.requireNonNull(f, "filter").conjuncts());
        }
        if (flat.isEmpty()) {
            throw new IllegalArgumentException("and of no filter");
        }
        return flat.size() == 1 ? flat.getFirst() : new And(flat);
    }

    /// Any of `filters`; nested `or`s are flattened, a single filter is itself.
    ///
    /// @param filters conditions to combine
    /// @return a reusable row condition for [Dataset#where]
    static Filter or(Filter... filters) {
        List<Filter> flat = new ArrayList<>();
        for (Filter f : filters) {
            if (Objects.requireNonNull(f, "filter") instanceof Or(List<Filter> inner)) {
                flat.addAll(inner);
            } else {
                flat.add(f);
            }
        }
        if (flat.isEmpty()) {
            throw new IllegalArgumentException("or of no filter");
        }
        return flat.size() == 1 ? flat.getFirst() : new Or(flat);
    }

    /// Negates a filter. A comparison involving a null column still yields unknown, so negating it does
    /// not select that row.
    ///
    /// @param filter condition to negate
    /// @return a reusable row condition for [Dataset#where]
    static Filter not(Filter filter) {
        return new Not(filter);
    }

    // --- using --------------------------------------------------------------------------------

    /// The value of this filter for `row`: `true`, `false`, or `null` when unknown (a `null` column on the
    /// way).
    ///
    /// @param row source row providing the referenced columns
    /// @return the SQL truth value, or `null` for unknown
    /// @throws IllegalArgumentException when the row has no such column, or a value cannot be
    ///                                  compared with the filter's
    Boolean evaluate(Row row);

    /// Whether `element` passes: a [Row], or a [Map] from column names to values.
    ///
    /// @param element row or map of column names to values
    /// @return whether this element satisfies the filter
    /// @throws IllegalArgumentException for any other element
    default boolean test(Object element) {
        Row row = switch (element) {
            case Row r -> r;
            case Map<?, ?> map -> Row.of(map);
            case null -> throw new IllegalArgumentException("A filter tests rows, not null");
            default ->
                throw new IllegalArgumentException("A filter tests rows or maps of columns, not "
                        + element.getClass().getName());
        };
        return Boolean.TRUE.equals(evaluate(row));
    }

    /// {@return the filters whose {@code and} this is: the parts of an {@link And}, else this filter
    /// alone}
    default List<Filter> conjuncts() {
        return this instanceof And(List<Filter> filters) ? filters : List.of(this);
    }

    /// {@return the names of the columns this filter reads}
    default Set<String> columns() {
        Set<String> names = new java.util.LinkedHashSet<>();
        collectColumns(this, names);
        return names;
    }

    /// The same filter with every `not` pushed down to a single column and removed there (`not(x < 3)` is
    /// `x >= 3`): exact under three-valued logic, and what a source that reasons on ranges (statistics,
    /// indexes) wants.
    ///
    /// @return a reusable row condition for [Dataset#where]
    default Filter withoutNot() {
        return switch (this) {
            case Compare c -> c;
            case IsNull n -> n;
            case And(List<Filter> fs) -> and(fs.stream().map(Filter::withoutNot).toList());
            case Or(List<Filter> fs) -> or(fs.stream().map(Filter::withoutNot).toArray(Filter[]::new));
            case Not(Compare(String column, Op op, Object value)) -> new Compare(column, op.negate(), value);
            case Not(IsNull(String column, boolean negated)) -> new IsNull(column, !negated);
            case Not(Not(Filter inner)) -> inner.withoutNot();
            case Not(And(List<Filter> fs)) ->
                or(fs.stream().map(f -> not(f).withoutNot()).toArray(Filter[]::new));
            case Not(Or(List<Filter> fs)) ->
                and(fs.stream().map(f -> not(f).withoutNot()).toList());
        };
    }

    /// The order of two values as filters compare them: integral numbers (`Byte`, `Short`, `Integer`,
    /// `Long`) as `long`s, other numbers as `double`s, or as [BigDecimal]s when one is a `BigDecimal` or a
    /// `BigInteger`, `NaN` and the infinities keeping their place; strings by Unicode code point (the
    /// order of their UTF-8 bytes); any other values of one class by their natural order.
    ///
    /// @param a left comparison operand
    /// @param b right comparison operand
    /// @return a negative, zero or positive result according to the order of the operands
    /// @throws IllegalArgumentException when the values cannot be compared
    static int compare(Object a, Object b) {
        Objects.requireNonNull(a, "a");
        Objects.requireNonNull(b, "b");
        if (a instanceof Number x && b instanceof Number y) {
            if (integral(x) && integral(y)) {
                return Long.compare(x.longValue(), y.longValue());
            }
            if (x instanceof BigDecimal
                    || y instanceof BigDecimal
                    || x instanceof BigInteger
                    || y instanceof BigInteger) {
                if (nonFinite(x) == 0 && nonFinite(y) == 0) {
                    return decimal(x).compareTo(decimal(y));
                }
                return Double.compare(nonFinite(x), nonFinite(y));
            }
            return Double.compare(x.doubleValue(), y.doubleValue());
        }
        if (a instanceof String x && b instanceof String y) {
            return compareCodePoints(x, y);
        }
        if (a.getClass() == b.getClass() && a instanceof Comparable<?>) {
            @SuppressWarnings("unchecked")
            Comparable<Object> comparable = (Comparable<Object>) a;
            return comparable.compareTo(b);
        }
        throw new IllegalArgumentException("Cannot compare " + a.getClass().getName() + " " + a + " with "
                + b.getClass().getName() + " " + b);
    }

    private static boolean integral(Number n) {
        return n instanceof Integer || n instanceof Long || n instanceof Short || n instanceof Byte;
    }

    /// `n` when it is an infinity or `NaN`, which no [BigDecimal] holds, else zero.
    private static double nonFinite(Number n) {
        boolean floating = n instanceof Double || n instanceof Float;
        return floating && !Double.isFinite(n.doubleValue()) ? n.doubleValue() : 0;
    }

    private static BigDecimal decimal(Number n) {
        return switch (n) {
            case BigDecimal d -> d;
            case BigInteger i -> new BigDecimal(i);
            default -> integral(n) ? BigDecimal.valueOf(n.longValue()) : BigDecimal.valueOf(n.doubleValue());
        };
    }

    private static int compareCodePoints(String x, String y) {
        int i = 0;
        int j = 0;
        while (i < x.length() && j < y.length()) {
            int cx = x.codePointAt(i);
            int cy = y.codePointAt(j);
            if (cx != cy) {
                return Integer.compare(cx, cy);
            }
            i += Character.charCount(cx);
            j += Character.charCount(cy);
        }
        return Boolean.compare(i < x.length(), j < y.length());
    }

    private static void collectColumns(Filter filter, Set<String> names) {
        switch (filter) {
            case Compare c -> names.add(c.column());
            case IsNull n -> names.add(n.column());
            case And(List<Filter> fs) -> fs.forEach(f -> collectColumns(f, names));
            case Or(List<Filter> fs) -> fs.forEach(f -> collectColumns(f, names));
            case Not(Filter f) -> collectColumns(f, names);
        }
    }

    private static String join(List<Filter> filters, String separator) {
        List<String> parts = new ArrayList<>();
        for (Filter f : filters) {
            parts.add(f instanceof And || f instanceof Or ? "(" + f + ")" : f.toString());
        }
        return String.join(separator, parts);
    }
}
