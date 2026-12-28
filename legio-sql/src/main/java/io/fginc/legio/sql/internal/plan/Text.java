package io.fginc.legio.sql.internal.plan;

import io.fginc.legio.sql.internal.exec.Expr;
import io.fginc.legio.sql.internal.exec.Expr.Operation;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * An expression as people read it. It is written from the {@link Expr} the members compute, so that it says what is
 * executed.
 *
 * @param binding how tightly its outermost operator binds, one of the constants: a looser one takes parentheses
 */
record Text(String sql, int binding) {

    private static final int OR = 0;
    private static final int AND = 1;
    private static final int NOT = 2;
    private static final int COMPARISON = 3;
    private static final int SUM = 4;
    private static final int PRODUCT = 5;
    private static final int SIGN = 6;
    private static final int ATOM = 7;

    @Override
    public String toString() {
        return sql;
    }

    /** What a column, or a call of a function, is written as. */
    static Text atom(String sql) {
        return new Text(sql, ATOM);
    }

    /** {@code name}, between quotes unless it is a plain word. */
    static String name(String name) {
        boolean plain = !Character.isDigit(name.codePointAt(0))
                && name.codePoints().allMatch(c -> Character.isLetterOrDigit(c) || c == '_');
        return plain ? name : '"' + name.replace("\"", "\"\"") + '"';
    }

    /** @param fields what each column {@code expression} refers to is written as */
    static Text of(Expr expression, List<Text> fields) {
        return switch (expression) {
            case Expr.Column(int index) -> fields.get(index);
            case Expr.Constant(Object value) -> constant(value);
            case Expr.Compare(var op, var as, Expr left, Expr right) ->
                binary(left, symbol(op), right, fields, COMPARISON, SUM, SUM);
            case Expr.Distinct(var as, Expr left, Expr right) ->
                binary(left, "IS DISTINCT FROM", right, fields, COMPARISON, SUM, SUM);
            case Expr.And(List<Expr> parts) -> new Text(joined(parts, " AND ", AND, fields), AND);
            case Expr.Or(List<Expr> parts) -> or(parts, fields);
            case Expr.Not(Expr operand) -> not(operand, fields);
            case Expr.IsNull(Expr operand) -> new Text(in(operand, SUM, fields) + " IS NULL", COMPARISON);
            case Expr.Is(boolean value, Expr operand) ->
                new Text(in(operand, SUM, fields) + " IS " + word(value), COMPARISON);
            case Expr.Arithmetic(Operation op, var as, Expr left, Expr right) -> arithmetic(op, left, right, fields);
            case Expr.Quotient(int scale, Expr left, Expr right) ->
                binary(left, "/", right, fields, PRODUCT, PRODUCT, SIGN);
            case Expr.Widen(var to, Expr operand) -> atom("CAST(" + of(operand, fields) + " AS " + to + ")");
            case Expr.Case(List<Expr.Branch> branches, Expr otherwise) -> branches(branches, otherwise, fields);
        };
    }

    /** {@code left = right}, each on the columns of its own table. */
    static String equality(Expr left, List<Text> leftFields, Expr right, List<Text> rightFields) {
        return in(left, SUM, leftFields) + " = " + in(right, SUM, rightFields);
    }

    /** One text for each part of a condition a row must pass entirely; none for {@code null}. */
    static List<String> conditions(Expr condition, List<Text> fields) {
        return parts(condition).stream().map(part -> of(part, fields).sql()).toList();
    }

    /** The parts a row must pass, none for {@code null}. */
    static List<Expr> parts(Expr condition) {
        return switch (condition) {
            case null -> List.of();
            case Expr.And(List<Expr> parts) -> parts;
            default -> List.of(condition);
        };
    }

    private static Text constant(Object value) {
        return switch (value) {
            case null -> atom("NULL");
            case Boolean b -> atom(word(b));
            case String s -> atom("'" + s.replace("'", "''") + "'");
            case LocalDate day -> atom("DATE '" + day + "'");
            default -> {
                // Both zeros of a double are equal in SQL.
                String number = value instanceof BigDecimal d ? d.toPlainString() : value.toString();
                String written = number.equals("-0.0") ? "0.0" : number;
                yield new Text(written, written.startsWith("-") ? SIGN : ATOM);
            }
        };
    }

    private static String word(boolean value) {
        return Boolean.toString(value).toUpperCase(Locale.ROOT);
    }

    private static String symbol(Expr.Comparison op) {
        return switch (op) {
            case EQ -> "=";
            case NE -> "<>";
            case LT -> "<";
            case LE -> "<=";
            case GT -> ">";
            case GE -> ">=";
        };
    }

    /** {@code expression} as an operand that must bind at least as tightly as {@code least}. */
    private static String in(Expr expression, int least, List<Text> fields) {
        Text text = of(expression, fields);
        return text.binding() < least ? "(" + text.sql() + ")" : text.sql();
    }

    private static Text binary(
            Expr left, String symbol, Expr right, List<Text> fields, int binding, int leastLeft, int leastRight) {
        return new Text(in(left, leastLeft, fields) + " " + symbol + " " + in(right, leastRight, fields), binding);
    }

    private static String joined(List<Expr> parts, String separator, int least, List<Text> fields) {
        return String.join(
                separator, parts.stream().map(part -> in(part, least, fields)).toList());
    }

    /** {@code a = 1 OR a = 2} as {@code a IN (1, 2)}: an IN is executed as comparisons. */
    private static Text or(List<Expr> parts, List<Text> fields) {
        List<Expr> values = new ArrayList<>();
        Expr tested = null;
        for (Expr part : parts) {
            if (!(part instanceof Expr.Compare(var op, var as, Expr left, Expr.Constant value))
                    || op != Expr.Comparison.EQ
                    || tested != null && !tested.equals(left)) {
                return new Text(joined(parts, " OR ", AND, fields), OR);
            }
            tested = left;
            values.add(value);
        }
        return new Text(in(tested, SUM, fields) + " IN (" + joined(values, ", ", OR, fields) + ")", COMPARISON);
    }

    private static Text not(Expr operand, List<Text> fields) {
        return switch (operand) {
            case Expr.IsNull(Expr value) -> new Text(in(value, SUM, fields) + " IS NOT NULL", COMPARISON);
            case Expr.Is(boolean value, Expr condition) ->
                new Text(in(condition, SUM, fields) + " IS NOT " + word(value), COMPARISON);
            case Expr.Distinct(var as, Expr left, Expr right) ->
                binary(left, "IS NOT DISTINCT FROM", right, fields, COMPARISON, SUM, SUM);
            default -> new Text("NOT " + in(operand, ATOM, fields), NOT);
        };
    }

    private static Text arithmetic(Operation op, Expr left, Expr right, List<Text> fields) {
        boolean minus = op == Operation.SUBTRACT && left.equals(new Expr.Constant(0))
                || op == Operation.MULTIPLY && left.equals(new Expr.Constant(-1d));
        if (minus) {
            return new Text("-" + in(right, ATOM, fields), SIGN);
        }
        return switch (op) {
            case ADD -> binary(left, "+", right, fields, SUM, SUM, PRODUCT);
            case SUBTRACT -> binary(left, "-", right, fields, SUM, SUM, PRODUCT);
            case MULTIPLY -> binary(left, "*", right, fields, PRODUCT, PRODUCT, SIGN);
            case DIVIDE -> binary(left, "/", right, fields, PRODUCT, PRODUCT, SIGN);
        };
    }

    private static Text branches(List<Expr.Branch> branches, Expr otherwise, List<Text> fields) {
        boolean firstNotNull = branches.stream()
                .allMatch(b -> b.condition() instanceof Expr.Not(Expr.IsNull(Expr tested))
                        && (b.value().equals(tested)
                                || b.value() instanceof Expr.Widen(var to, Expr widened) && widened.equals(tested)));
        if (firstNotNull) {
            List<Expr> values = new ArrayList<>();
            branches.forEach(branch -> values.add(branch.value()));
            values.add(otherwise);
            return atom("COALESCE(" + joined(values, ", ", OR, fields) + ")");
        }
        StringBuilder text = new StringBuilder("CASE");
        for (Expr.Branch branch : branches) {
            text.append(" WHEN ").append(of(branch.condition(), fields));
            text.append(" THEN ").append(of(branch.value(), fields));
        }
        return atom(text + " ELSE " + of(otherwise, fields) + " END");
    }
}
