package io.fginc.legio.sql.internal.plan;

import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlType;
import io.fginc.legio.sql.internal.exec.Expr;
import java.util.List;
import java.util.Optional;

/**
 * The part of a condition a source can use to read fewer rows. The condition is tested again on the rows read, so a
 * source may keep too many of them but must not drop one: a test is offered only when no reader or database can take
 * a row we want for one we do not.
 *
 * <p>A source {@linkplain #filters known to compare as we do} is offered every comparison of a column with a literal of
 * its kind, and may refuse some. Any other source is offered less:
 *
 * <ul>
 *   <li>Text: equality only. Under a collation that ignores case, a database drops rows from {@code <>} and orders
 *       others differently, but its {@code =} always keeps equal texts.
 *   <li>Dates: nothing but {@code IS NOT NULL}. A database may keep a time in what it calls a date, and a driver may
 *       give a null for a date Java has not.
 * </ul>
 *
 * <p>Booleans are only tested for null. Some readers tell the two zeros of a double apart, so a comparison with zero is
 * offered as one that keeps both or neither.
 */
final class Pushdown {

    private Pushdown() {}

    /**
     * A filter for a condition.
     *
     * @param whole whether it is the condition itself, not a weaker one
     */
    record Offered(Filter filter, boolean whole) {}

    /**
     * What a source can be given of {@code condition}, empty for nothing.
     *
     * @param exact whether the source gives exactly the rows a {@link Filter} keeps, as those of Legio do
     */
    static Optional<Offered> offered(Expr condition, List<SqlColumn> columns, boolean exact) {
        return new Offer(columns, exact).when(true, condition);
    }

    /** {@code filter} as an expression, to be written as the others. */
    static Expr expression(Filter filter, List<SqlColumn> columns) {
        return switch (filter) {
            case Filter.Compare(String column, Filter.Op op, Object value) ->
                new Expr.Compare(
                        comparison(op), type(column, columns), column(column, columns), new Expr.Constant(value));
            case Filter.IsNull(String column, boolean negated) -> {
                Expr test = new Expr.IsNull(column(column, columns));
                yield negated ? new Expr.Not(test) : test;
            }
            case Filter.And(List<Filter> filters) ->
                new Expr.And(filters.stream().map(f -> expression(f, columns)).toList());
            case Filter.Or(List<Filter> filters) ->
                new Expr.Or(filters.stream().map(f -> expression(f, columns)).toList());
            case Filter.Not(Filter operand) -> new Expr.Not(expression(operand, columns));
        };
    }

    private static Expr.Column column(String name, List<SqlColumn> columns) {
        return new Expr.Column(columns.stream().map(SqlColumn::name).toList().indexOf(name));
    }

    private static SqlType.Kind type(String name, List<SqlColumn> columns) {
        return columns.get(column(name, columns).index()).type().kind();
    }

    private static Expr.Comparison comparison(Filter.Op op) {
        return switch (op) {
            case EQ -> Expr.Comparison.EQ;
            case NE -> Expr.Comparison.NE;
            case LT -> Expr.Comparison.LT;
            case LE -> Expr.Comparison.LE;
            case GT -> Expr.Comparison.GT;
            case GE -> Expr.Comparison.GE;
        };
    }

    private record Offer(List<SqlColumn> columns, boolean exact) {

        /** A filter true at least each time {@code condition} is {@code value}; empty without any useful one. */
        Optional<Offered> when(boolean value, Expr condition) {
            return switch (condition) {
                case Expr.Compare(var op, var as, Expr.Column(int i), Expr.Constant(Object literal)) ->
                    comparison(columns.get(i), operator(op, value), literal);
                case Expr.Compare(var op, var as, Expr.Constant(Object literal), Expr.Column(int i)) ->
                    comparison(columns.get(i), mirrored(operator(op, value)), literal);
                case Expr.IsNull(Expr.Column(int i)) -> {
                    SqlColumn column = columns.get(i);
                    boolean trusted = exact || !value || column.type().kind() != SqlType.Kind.DATE;
                    yield trusted
                            ? Optional.of(new Offered(new Filter.IsNull(column.name(), !value), true))
                            : Optional.empty();
                }
                case Expr.Not(Expr operand) -> when(!value, operand);
                case Expr.And(List<Expr> parts) -> value ? all(true, parts) : any(false, parts);
                case Expr.Or(List<Expr> parts) -> value ? any(true, parts) : all(false, parts);
                default -> Optional.empty();
            };
        }

        /** Every one of {@code parts} is {@code value}: those no filter tests are left out. */
        private Optional<Offered> all(boolean value, List<Expr> parts) {
            List<Offered> offered =
                    parts.stream().flatMap(p -> when(value, p).stream()).toList();
            if (offered.isEmpty()) {
                return Optional.empty();
            }
            boolean whole = offered.size() == parts.size() && offered.stream().allMatch(Offered::whole);
            return Optional.of(
                    new Offered(Filter.and(offered.stream().map(Offered::filter).toList()), whole));
        }

        /** One of {@code parts} is {@code value}: rows of a part no filter tests would be missing. */
        private Optional<Offered> any(boolean value, List<Expr> parts) {
            List<Offered> offered =
                    parts.stream().flatMap(p -> when(value, p).stream()).toList();
            return offered.size() < parts.size()
                    ? Optional.empty()
                    : Optional.of(new Offered(
                            Filter.or(offered.stream().map(Offered::filter).toArray(Filter[]::new)),
                            offered.stream().allMatch(Offered::whole)));
        }

        private Optional<Offered> comparison(SqlColumn column, Filter.Op op, Object value) {
            if (value == null) {
                return Optional.empty();
            }
            Object literal = switch (column.type().kind()) {
                case INTEGER, BIGINT -> value instanceof Integer || value instanceof Long ? value : null;
                case DECIMAL -> value instanceof Double ? null : Expr.exact(value);
                case DOUBLE -> ((Number) value).doubleValue();
                case VARCHAR -> exact || op == Filter.Op.EQ ? value : null;
                case DATE -> exact ? value : null;
                case BOOLEAN -> null;
            };
            if (literal == null) {
                return Optional.empty();
            }
            return Optional.of(new Offered(
                    literal instanceof Double d && d == 0
                            ? zero(column.name(), op)
                            : new Filter.Compare(column.name(), op, literal),
                    true));
        }
    }

    /** {@code column} compared with zero, both zeros being equal, for a source that may put -0.0 before 0.0. */
    private static Filter zero(String column, Filter.Op op) {
        return switch (op) {
            case EQ -> Filter.and(Filter.ge(column, -0d), Filter.le(column, 0d));
            case NE -> Filter.or(Filter.lt(column, -0d), Filter.gt(column, 0d));
            case LT -> Filter.lt(column, -0d);
            case LE -> Filter.le(column, 0d);
            case GT -> Filter.gt(column, 0d);
            case GE -> Filter.ge(column, -0d);
        };
    }

    /** The operator that holds when {@code op} gives {@code value}. */
    private static Filter.Op operator(Expr.Comparison op, boolean value) {
        return value ? operator(op) : operator(op).negate();
    }

    private static Filter.Op operator(Expr.Comparison op) {
        return switch (op) {
            case EQ -> Filter.Op.EQ;
            case NE -> Filter.Op.NE;
            case LT -> Filter.Op.LT;
            case LE -> Filter.Op.LE;
            case GT -> Filter.Op.GT;
            case GE -> Filter.Op.GE;
        };
    }

    /** {@code op} once its sides are swapped. */
    private static Filter.Op mirrored(Filter.Op op) {
        return switch (op) {
            case EQ, NE -> op;
            case LT -> Filter.Op.GT;
            case LE -> Filter.Op.GE;
            case GT -> Filter.Op.LT;
            case GE -> Filter.Op.LE;
        };
    }
}
