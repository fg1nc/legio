package io.fginc.legio.dataset.jdbc;

import io.fginc.legio.dataset.api.Filter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * A filter shared between a database and the member that reads it, so that the rows are those {@link Filter} keeps.
 *
 * <p>A database compares with its own rules: collations, spaces at the end of a text, {@code NaN}, the sign of zero,
 * numbers of another type. Each part of the filter goes to it as a condition true at least for the rows wanted, or not
 * at all, and is tested again on the rows fetched. Only a comparison Java cannot make, such as a time with an offset
 * against a column read without one, is left to the database alone, as it is written.
 *
 * @param sql        conditions for a {@code WHERE}, all of which must hold
 * @param parameters the values of their {@code ?}, in order
 * @param check      what to test on the rows fetched, {@code null} for nothing
 */
record Conditions(List<String> sql, List<Object> parameters, Filter check) {

    /** Names PostgreSQL gives to types it compares with a text parameter; its driver says "text" of enums as well. */
    private static final Set<String> POSTGRESQL_TEXTS = Set.of("text", "varchar", "bpchar", "name", "citext");

    /** A double below this is one integer at most: from there on, several integers read as doubles are the same one. */
    private static final double EXACT_INTEGERS = 1L << 53;

    private static final LocalDate LAST_DAY = LocalDate.of(9999, 12, 31);

    static Conditions of(Relation relation, Filter filter) {
        List<String> sql = new ArrayList<>();
        List<Object> parameters = new ArrayList<>();
        List<Filter> check = new ArrayList<>();
        if (filter != null) {
            for (Filter part : filter.withoutNot().conjuncts()) {
                Condition condition;
                if (decidedByDatabase(relation, part)) {
                    condition = asWritten(relation, part);
                } else {
                    condition = wide(relation, part);
                    check.add(part);
                }
                if (condition != null) {
                    sql.add("(" + condition.sql() + ")");
                    parameters.addAll(condition.parameters());
                }
            }
        }
        return new Conditions(sql, parameters, check.isEmpty() ? null : Filter.and(check));
    }

    private record Condition(String sql, List<Object> parameters) {

        static Condition of(String sql, Object... parameters) {
            return new Condition(sql, List.of(parameters));
        }

        static Condition joined(List<Condition> parts, String separator) {
            List<Object> parameters = new ArrayList<>();
            List<String> sql = new ArrayList<>();
            for (Condition part : parts) {
                sql.add("(" + part.sql() + ")");
                parameters.addAll(part.parameters());
            }
            return new Condition(String.join(separator, sql), parameters);
        }
    }

    // --- what the database decides alone --------------------------------------------------------

    /** Whether {@code filter} compares a column to a value of a nature Java does not compare with those it reads. */
    private static boolean decidedByDatabase(Relation relation, Filter filter) {
        return switch (filter) {
            case Filter.Compare(String column, Filter.Op op, Object value) -> {
                int index = relation.index(column);
                yield index < 0 || !sameNature(relation.columns().get(index).type(), value);
            }
            case Filter.IsNull(String column, boolean negated) -> relation.index(column) < 0;
            case Filter.And(List<Filter> parts) -> parts.stream().anyMatch(p -> decidedByDatabase(relation, p));
            case Filter.Or(List<Filter> parts) -> parts.stream().anyMatch(p -> decidedByDatabase(relation, p));
            case Filter.Not(Filter inner) -> decidedByDatabase(relation, inner);
        };
    }

    private static boolean sameNature(int type, Object value) {
        return switch (type) {
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT -> value instanceof Number;
            case Types.NUMERIC, Types.DECIMAL, Types.REAL, Types.FLOAT, Types.DOUBLE -> value instanceof Number;
            case Types.CHAR, Types.VARCHAR, Types.LONGVARCHAR -> value instanceof String;
            case Types.NCHAR, Types.NVARCHAR, Types.LONGNVARCHAR -> value instanceof String;
            case Types.BIT, Types.BOOLEAN -> value instanceof Boolean;
            case Types.DATE -> value instanceof LocalDate;
            // Times depend on the zone of the driver, other types on the database.
            default -> false;
        };
    }

    private static Condition asWritten(Relation relation, Filter filter) {
        return switch (filter) {
            case Filter.Compare(String column, Filter.Op op, Object value) ->
                Condition.of(name(relation, column) + " " + op.symbol() + " ?", value);
            case Filter.IsNull(String column, boolean negated) -> isNull(name(relation, column), negated);
            case Filter.And(List<Filter> parts) ->
                Condition.joined(parts.stream().map(p -> asWritten(relation, p)).toList(), " AND ");
            case Filter.Or(List<Filter> parts) ->
                Condition.joined(parts.stream().map(p -> asWritten(relation, p)).toList(), " OR ");
            case Filter.Not(Filter inner) -> throw new IllegalStateException("Not without its negation: " + inner);
        };
    }

    /** The column as the database names it, or as the filter does, which the database will then judge. */
    private static String name(Relation relation, String column) {
        int index = relation.index(column);
        String reference = index < 0 ? null : relation.reference(index);
        return reference == null ? Sql.name(column) : reference;
    }

    private static Condition isNull(String name, boolean negated) {
        return Condition.of(name + (negated ? " IS NOT NULL" : " IS NULL"));
    }

    // --- what the member tests again ------------------------------------------------------------

    /** A condition true for every row {@code filter} keeps, {@code null} without any useful one. */
    private static Condition wide(Relation relation, Filter filter) {
        return switch (filter) {
            case Filter.Compare(String column, Filter.Op op, Object value) -> {
                int index = relation.index(column);
                String name = relation.reference(index);
                yield name == null
                        ? null
                        : comparison(relation, relation.columns().get(index), name, op, value);
            }
            case Filter.IsNull(String column, boolean negated) -> {
                int index = relation.index(column);
                String name = relation.reference(index);
                yield name == null
                                || !negated
                                        && nullsDates(
                                                relation, relation.columns().get(index))
                        ? null
                        : isNull(name, negated);
            }
            case Filter.And(List<Filter> parts) -> {
                List<Condition> useful = useful(relation, parts);
                yield useful.isEmpty() ? null : Condition.joined(useful, " AND ");
            }
            case Filter.Or(List<Filter> parts) -> {
                List<Condition> useful = useful(relation, parts);
                yield useful.size() < parts.size() ? null : Condition.joined(useful, " OR ");
            }
            case Filter.Not(Filter inner) -> throw new IllegalStateException("Not without its negation: " + inner);
        };
    }

    private static List<Condition> useful(Relation relation, List<Filter> parts) {
        List<Condition> useful = new ArrayList<>();
        for (Filter part : parts) {
            Condition condition = wide(relation, part);
            if (condition != null) {
                useful.add(condition);
            }
        }
        return useful;
    }

    /** Whether the driver may give a null for a date the database holds: MySQL has a month and a day zero. */
    private static boolean nullsDates(Relation relation, Relation.Column column) {
        boolean mysql =
                relation.product().contains("MySQL") || relation.product().contains("MariaDB");
        return mysql && (column.type() == Types.DATE || column.type() == Types.TIMESTAMP);
    }

    private static Condition comparison(
            Relation relation, Relation.Column column, String name, Filter.Op op, Object value) {
        return switch (column.type()) {
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT ->
                exact(name, op, (Number) value, EXACT_INTEGERS);
            case Types.NUMERIC, Types.DECIMAL -> exact(name, op, (Number) value, Double.POSITIVE_INFINITY);
            case Types.FLOAT, Types.DOUBLE -> floating(name, op, (Number) value);
            case Types.CHAR, Types.VARCHAR, Types.LONGVARCHAR, Types.NCHAR, Types.NVARCHAR, Types.LONGNVARCHAR ->
                text(relation, column, name, op, (String) value);
            case Types.BIT, Types.BOOLEAN -> bool(name, op, (Boolean) value);
            case Types.DATE -> date(name, op, (LocalDate) value);
            // Of a REAL, drivers may give fewer digits than the database compares.
            default -> null;
        };
    }

    /** A column of exact numbers. */
    private static Condition exact(String name, Filter.Op op, Number value, double limit) {
        if (!(value instanceof Double || value instanceof Float)) {
            Object bound = value instanceof BigInteger i ? new BigDecimal(i) : value;
            return Condition.of(name + " " + op.symbol() + " ?", bound);
        }
        double d = value.doubleValue();
        if (!(Math.abs(d) < limit)) {
            return null;
        }
        // An integer read as a double is after -0.0 when it is zero.
        if (isNegativeZero(d) && op == Filter.Op.NE) {
            return null;
        }
        String symbol = isNegativeZero(d) && op == Filter.Op.GT ? ">=" : op.symbol();
        return Condition.of(name + " " + symbol + " ?", BigDecimal.valueOf(d));
    }

    /** A column of doubles. */
    private static Condition floating(String name, Filter.Op op, Number value) {
        double d = value.doubleValue();
        boolean decimal = value instanceof BigDecimal || value instanceof BigInteger;
        if (!Double.isFinite(d) || decimal && Filter.compare(d, value) != 0) {
            return null;
        }
        // Filter puts -0.0 before 0.0 and NaN after every number. Databases find both zeros equal, and some find NaN
        // neither above nor equal to anything: a condition on what must not hold keeps it.
        return switch (op) {
            case EQ -> Condition.of(name + " = ?", d);
            case NE -> d == 0 ? null : Condition.of("NOT (" + name + " = ?)", d);
            case LT -> Condition.of(name + (d == 0 && !isNegativeZero(d) ? " <= ?" : " < ?"), d);
            case LE -> Condition.of(name + " <= ?", d);
            case GT -> Condition.of("NOT (" + name + (isNegativeZero(d) ? " < ?)" : " <= ?)"), d);
            case GE -> Condition.of("NOT (" + name + " < ?)", d);
        };
    }

    private static boolean isNegativeZero(double value) {
        return Double.valueOf(value).equals(-0d);
    }

    /**
     * Equality alone: every collation finds a text equal to itself, but may find others equal too, and has its own order.
     * PostgreSQL drops the spaces at the end of a {@code CHAR} before it compares it with a text.
     */
    private static Condition text(Relation relation, Relation.Column column, String name, Filter.Op op, String value) {
        boolean padded = column.type() == Types.CHAR || column.type() == Types.NCHAR;
        boolean other = relation.product().equals("PostgreSQL") && !POSTGRESQL_TEXTS.contains(column.typeName());
        boolean sendable =
                value.indexOf('\0') < 0 && StandardCharsets.UTF_8.newEncoder().canEncode(value);
        return op != Filter.Op.EQ || other || !sendable || padded && value.endsWith(" ")
                ? null
                : Condition.of(name + " = ?", value);
    }

    /** By what is false: some databases keep a number, any but zero being true. */
    private static Condition bool(String name, Filter.Op op, boolean value) {
        return switch (op) {
            case EQ -> Condition.of(name + (value ? " <> ?" : " = ?"), false);
            case NE -> Condition.of(name + (value ? " = ?" : " <> ?"), false);
            default -> null;
        };
    }

    /**
     * By whole days, as the column may hold times its driver drops. Only from 1583, as the calendars of the driver and
     * of the database may differ before, to the last day of 9999, after which a database may have no other.
     */
    private static Condition date(String name, Filter.Op op, LocalDate day) {
        if (day.getYear() < 1583 || day.isAfter(LAST_DAY)) {
            return null;
        }
        LocalDate next = day.equals(LAST_DAY) ? null : day.plusDays(1);
        return switch (op) {
            case LT -> Condition.of(name + " < ?", day);
            case GE -> Condition.of(name + " >= ?", day);
            case EQ ->
                next == null
                        ? Condition.of(name + " >= ?", day)
                        : Condition.of(name + " >= ? AND " + name + " < ?", day, next);
            case NE -> next == null ? null : Condition.of(name + " < ? OR " + name + " >= ?", day, next);
            case LE -> next == null ? null : Condition.of(name + " < ?", next);
            case GT -> next == null ? null : Condition.of(name + " >= ?", next);
        };
    }
}
