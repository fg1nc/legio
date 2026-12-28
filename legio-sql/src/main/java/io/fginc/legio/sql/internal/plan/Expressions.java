package io.fginc.legio.sql.internal.plan;

import io.fginc.legio.sql.SqlRefusedException;
import io.fginc.legio.sql.SqlType;
import io.fginc.legio.sql.internal.exec.Expr;
import io.fginc.legio.sql.internal.exec.Expr.Comparison;
import io.fginc.legio.sql.internal.exec.Expr.Operation;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.util.DateString;

/**
 * Translates Calcite's expressions to {@link Expr}s. Every conversion Calcite adds is checked again: one that
 * could lose a digit refuses the query.
 */
final class Expressions {

    /**
     * Deepest nesting accepted: Java deserialization stops at 256 objects, and an expression takes up to three by
     * level, below the ten or so of the task that carries it.
     */
    private static final int MAX_DEPTH = 64;

    private Expressions() {}

    static Expr translate(RexNode node) {
        return translate(node, 1);
    }

    private static Expr translate(RexNode node, int depth) {
        if (depth > MAX_DEPTH) {
            throw new SqlRefusedException(
                    "Unsupported SQL: an expression nested more than " + MAX_DEPTH + " levels deep");
        }
        return switch (node) {
            case RexInputRef column -> {
                Types.fromCalcite(column.getType());
                yield new Expr.Column(column.getIndex());
            }
            case RexLiteral literal -> new Expr.Constant(constant(literal));
            case RexCall call -> call(call, depth + 1);
            default -> throw unsupported(node);
        };
    }

    private static Object constant(RexLiteral literal) {
        SqlType type = Types.fromCalcite(literal.getType());
        if (type == null || literal.isNull()) {
            return null;
        }
        return switch (type.kind()) {
            case BOOLEAN -> literal.getValueAs(Boolean.class);
            case INTEGER -> literal.getValueAs(BigDecimal.class).intValueExact();
            case BIGINT -> literal.getValueAs(BigDecimal.class).longValueExact();
            case DOUBLE -> {
                Double value = literal.getValueAs(Double.class);
                if (value == null || value.isInfinite()) {
                    throw new SqlRefusedException("A number out of the range of DOUBLE: " + literal);
                }
                yield value;
            }
            case DECIMAL -> literal.getValueAs(BigDecimal.class).setScale(type.scale());
            case VARCHAR -> literal.getValueAs(String.class);
            case DATE ->
                LocalDate.parse(Objects.requireNonNull(literal.getValueAs(DateString.class))
                        .toString());
        };
    }

    private static Expr call(RexCall call, int depth) {
        List<RexNode> operands = call.getOperands();
        return switch (call.getKind()) {
            case AND -> new Expr.And(flat(call, depth));
            case OR -> new Expr.Or(flat(call, depth));
            case NOT -> new Expr.Not(condition(operands.getFirst(), depth));
            case IS_NULL -> new Expr.IsNull(translate(operands.getFirst(), depth));
            case IS_NOT_NULL -> new Expr.Not(new Expr.IsNull(translate(operands.getFirst(), depth + 1)));
            case IS_TRUE -> new Expr.Is(true, condition(operands.getFirst(), depth));
            case IS_FALSE -> new Expr.Is(false, condition(operands.getFirst(), depth));
            case IS_NOT_TRUE -> new Expr.Not(new Expr.Is(true, condition(operands.getFirst(), depth + 1)));
            case IS_NOT_FALSE -> new Expr.Not(new Expr.Is(false, condition(operands.getFirst(), depth + 1)));
            case EQUALS -> compare(Comparison.EQ, call, depth);
            case NOT_EQUALS -> compare(Comparison.NE, call, depth);
            case LESS_THAN -> compare(Comparison.LT, call, depth);
            case LESS_THAN_OR_EQUAL -> compare(Comparison.LE, call, depth);
            case GREATER_THAN -> compare(Comparison.GT, call, depth);
            case GREATER_THAN_OR_EQUAL -> compare(Comparison.GE, call, depth);
            case IS_DISTINCT_FROM -> distinct(call, depth);
            case IS_NOT_DISTINCT_FROM -> new Expr.Not(distinct(call, depth + 1));
            case PLUS -> arithmetic(Operation.ADD, call, depth);
            case MINUS -> arithmetic(Operation.SUBTRACT, call, depth);
            case TIMES -> arithmetic(Operation.MULTIPLY, call, depth);
            case DIVIDE -> arithmetic(Operation.DIVIDE, call, depth);
            case PLUS_PREFIX -> number(call, operands.getFirst(), depth);
            case MINUS_PREFIX -> negate(call, depth);
            case CASE -> branches(call, depth);
            case CAST -> widened(operands.getFirst(), Types.fromCalcite(call.getType()), depth);
            default -> throw unsupported(call);
        };
    }

    /** The parts of nested calls of the same operator, which Calcite nests by two. */
    private static List<Expr> flat(RexCall call, int depth) {
        List<Expr> parts = new ArrayList<>();
        flatten(call, call.getKind(), depth, parts);
        return parts;
    }

    private static void flatten(RexCall call, SqlKind kind, int depth, List<Expr> parts) {
        for (RexNode operand : call.getOperands()) {
            if (operand instanceof RexCall inner && inner.getKind() == kind) {
                flatten(inner, kind, depth, parts);
            } else {
                parts.add(condition(operand, depth));
            }
        }
    }

    private static Expr condition(RexNode node, int depth) {
        SqlType type = Types.fromCalcite(node.getType());
        if (type != null && type.kind() != SqlType.Kind.BOOLEAN) {
            throw unsupported(node);
        }
        return translate(node, depth);
    }

    private static Expr compare(Comparison op, RexCall call, int depth) {
        RexNode left = unconverted(call.getOperands().get(0));
        RexNode right = unconverted(call.getOperands().get(1));
        return new Expr.Compare(op, comparable(left, right), translate(left, depth), translate(right, depth));
    }

    /** Both sides of an equality, without needless conversions, and the type they are compared as. */
    record Equality(SqlType.Kind as, RexNode left, RexNode right) {}

    static Equality equality(RexNode node) {
        RexNode left = unconverted(((RexCall) node).getOperands().get(0));
        RexNode right = unconverted(((RexCall) node).getOperands().get(1));
        return new Equality(comparable(left, right), left, right);
    }

    private static Expr distinct(RexCall call, int depth) {
        RexNode left = unconverted(call.getOperands().get(0));
        RexNode right = unconverted(call.getOperands().get(1));
        return new Expr.Distinct(comparable(left, right), translate(left, depth), translate(right, depth));
    }

    /**
     * What is compared, without the conversion of an exact number to another exact type. Calcite adds some, to a common
     * type that may have too few digits; comparing exact numbers needs none.
     */
    private static RexNode unconverted(RexNode node) {
        return node.getKind() == SqlKind.CAST
                        && exact(node)
                        && exact(((RexCall) node).getOperands().getFirst())
                ? unconverted(((RexCall) node).getOperands().getFirst())
                : node;
    }

    private static boolean exact(RexNode node) {
        SqlType type = Types.fromCalcite(node.getType());
        return type != null && Types.numeric(type) && type.kind() != SqlType.Kind.DOUBLE;
    }

    private static SqlType.Kind comparable(RexNode left, RexNode right) {
        SqlType a = Types.fromCalcite(left.getType());
        SqlType b = Types.fromCalcite(right.getType());
        if (a == null || b == null) {
            // Beside a bare NULL, the values are never compared.
            return SqlType.Kind.BOOLEAN;
        }
        if (Types.numeric(a) && Types.numeric(b)) {
            return Types.common(a, b);
        }
        if (a.kind() != b.kind()) {
            throw new SqlRefusedException("Unsupported SQL: comparing " + a + " with " + b);
        }
        return a.kind();
    }

    private static Expr arithmetic(Operation op, RexCall call, int depth) {
        if (call.getOperands().size() != 2) {
            throw unsupported(call);
        }
        RexNode left = call.getOperands().get(0);
        RexNode right = call.getOperands().get(1);
        SqlType type = Types.fromCalcite(call.getType());
        SqlType a = Types.fromCalcite(left.getType());
        SqlType b = Types.fromCalcite(right.getType());
        if (type == null || a == null || b == null) {
            return new Expr.Constant(null);
        }
        if (!Types.numeric(a) || !Types.numeric(b) || Types.common(a, b) != type.kind()) {
            throw unsupported(call);
        }
        if (op == Operation.DIVIDE && type.kind() == SqlType.Kind.DECIMAL) {
            return new Expr.Quotient(type.scale(), translate(left, depth), translate(right, depth));
        }
        if (type.kind() == SqlType.Kind.DECIMAL) {
            int scale = op == Operation.MULTIPLY
                    ? Types.scale(a) + Types.scale(b)
                    : Math.max(Types.scale(a), Types.scale(b));
            if (scale != type.scale()) {
                throw new SqlRefusedException("Unsupported SQL: an exact result of more than " + SqlType.MAX_PRECISION
                        + " digits, " + a + " " + call.getOperator() + " " + b);
            }
        }
        return new Expr.Arithmetic(op, type.kind(), translate(left, depth), translate(right, depth));
    }

    private static Expr negate(RexCall call, int depth) {
        RexNode operand = call.getOperands().getFirst();
        Expr value = number(call, operand, depth);
        SqlType type = Types.fromCalcite(operand.getType());
        if (type == null) {
            return value;
        }
        // Not 0 - x for a double, which would lose the sign of a zero.
        return type.kind() == SqlType.Kind.DOUBLE
                ? new Expr.Arithmetic(Operation.MULTIPLY, type.kind(), new Expr.Constant(-1d), value)
                : new Expr.Arithmetic(Operation.SUBTRACT, type.kind(), new Expr.Constant(0), value);
    }

    private static Expr number(RexCall call, RexNode operand, int depth) {
        SqlType type = Types.fromCalcite(operand.getType());
        if (type != null && !Types.numeric(type)) {
            throw unsupported(call);
        }
        return translate(operand, depth);
    }

    /** Operands: condition, value, condition, value... and the value without any true condition. */
    private static Expr branches(RexCall call, int depth) {
        SqlType type = Types.fromCalcite(call.getType());
        List<RexNode> operands = call.getOperands();
        List<Expr.Branch> branches = new ArrayList<>();
        for (int i = 0; i + 1 < operands.size(); i += 2) {
            branches.add(new Expr.Branch(
                    condition(operands.get(i), depth + 1), widened(operands.get(i + 1), type, depth + 1)));
        }
        return new Expr.Case(branches, widened(operands.getLast(), type, depth));
    }

    /** {@code node} in {@code type}. */
    private static Expr widened(RexNode node, SqlType type, int depth) {
        SqlType from = Types.fromCalcite(node.getType());
        if (from == null) {
            return translate(node, depth);
        }
        if (type == null || !Types.widens(from, type)) {
            throw new SqlRefusedException("Unsupported SQL: converting " + from + " to " + type);
        }
        if (from.equals(type)) {
            return translate(node, depth);
        }
        Expr widened = new Expr.Widen(type, translate(node, depth + 1));
        return node instanceof RexLiteral ? new Expr.Constant(widened.eval(new Object[0])) : widened;
    }

    private static SqlRefusedException unsupported(RexNode node) {
        return new SqlRefusedException("Unsupported SQL: " + node + ". " + Syntax.SUPPORTED);
    }
}
