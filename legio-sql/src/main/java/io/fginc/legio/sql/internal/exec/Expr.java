package io.fginc.legio.sql.internal.exec;

import io.fginc.legio.sql.SqlType;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.List;

/**
 * An expression as the members compute it, on the values of one row in the classes {@link SqlType} gives for
 * results. {@code null} is the SQL null; a condition is {@code true}, {@code false} or {@code null} for
 * unknown. The planner has checked the types: an expression never guesses a conversion.
 *
 * <p>Sent to the members with Java serialization: nothing here may refer to Calcite.
 */
public sealed interface Expr extends Serializable {

    /**
     * @return the value, {@code null} for null
     * @throws ArithmeticException when an exact result does not fit its type
     */
    Object eval(Object[] row);

    /** The value at {@code index} of the row. */
    record Column(int index) implements Expr {
        @Override
        public Object eval(Object[] row) {
            return row[index];
        }
    }

    /** A literal, {@code null} included. */
    record Constant(Object value) implements Expr {
        @Override
        public Object eval(Object[] row) {
            return value;
        }
    }

    /** The comparison operators. */
    enum Comparison {
        EQ,
        NE,
        LT,
        LE,
        GT,
        GE;

        boolean holds(int order) {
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

    /** {@code left op right}, both compared as {@code as}; unknown when either is null. */
    record Compare(Comparison op, SqlType.Kind as, Expr left, Expr right) implements Expr {
        @Override
        public Boolean eval(Object[] row) {
            Object l = left.eval(row);
            Object r = right.eval(row);
            return l == null || r == null ? null : op.holds(Values.compare(as, l, r));
        }
    }

    /** {@code IS DISTINCT FROM}, never unknown: two nulls are the same. */
    record Distinct(SqlType.Kind as, Expr left, Expr right) implements Expr {
        @Override
        public Boolean eval(Object[] row) {
            Object l = left.eval(row);
            Object r = right.eval(row);
            return l == null || r == null ? l != r : Values.compare(as, l, r) != 0;
        }
    }

    /** Stops at the first false part. */
    record And(List<Expr> parts) implements Expr {
        public And {
            parts = List.copyOf(parts);
        }

        @Override
        public Boolean eval(Object[] row) {
            boolean unknown = false;
            for (Expr part : parts) {
                Boolean b = (Boolean) part.eval(row);
                if (b == null) {
                    unknown = true;
                } else if (!b) {
                    return false;
                }
            }
            return unknown ? null : true;
        }
    }

    /** Stops at the first true part. */
    record Or(List<Expr> parts) implements Expr {
        public Or {
            parts = List.copyOf(parts);
        }

        @Override
        public Boolean eval(Object[] row) {
            boolean unknown = false;
            for (Expr part : parts) {
                Boolean b = (Boolean) part.eval(row);
                if (b == null) {
                    unknown = true;
                } else if (b) {
                    return true;
                }
            }
            return unknown ? null : false;
        }
    }

    record Not(Expr operand) implements Expr {
        @Override
        public Boolean eval(Object[] row) {
            Boolean b = (Boolean) operand.eval(row);
            return b == null ? null : !b;
        }
    }

    record IsNull(Expr operand) implements Expr {
        @Override
        public Boolean eval(Object[] row) {
            return operand.eval(row) == null;
        }
    }

    /** {@code IS TRUE} or {@code IS FALSE}: false when unknown. */
    record Is(boolean value, Expr operand) implements Expr {
        @Override
        public Boolean eval(Object[] row) {
            return Boolean.valueOf(value).equals(operand.eval(row));
        }
    }

    /** The operators on two numbers. */
    enum Operation {
        ADD,
        SUBTRACT,
        MULTIPLY,
        /** Towards zero for integers, never by zero. {@link Quotient} divides decimals. */
        DIVIDE
    }

    /** {@code left op right} computed in {@code as}, the type of the result. */
    record Arithmetic(Operation op, SqlType.Kind as, Expr left, Expr right) implements Expr {
        @Override
        public Object eval(Object[] row) {
            Object l = left.eval(row);
            Object r = right.eval(row);
            return l == null || r == null ? null : Values.compute(op, as, (Number) l, (Number) r);
        }
    }

    /**
     * The quotient of two exact numbers, rounded to {@code scale} digits after the point, half away from zero as
     * PostgreSQL does. Division by zero and a quotient of too many digits fail.
     */
    record Quotient(int scale, Expr left, Expr right) implements Expr {
        @Override
        public Object eval(Object[] row) {
            Object l = left.eval(row);
            Object r = right.eval(row);
            return l == null || r == null ? null : Values.divide(l, r, scale);
        }
    }

    /** The value in a wider type, scale included. */
    record Widen(SqlType to, Expr operand) implements Expr {
        @Override
        public Object eval(Object[] row) {
            Object value = operand.eval(row);
            return value == null ? null : Values.widen(to, value);
        }
    }

    /** The value of the first branch whose condition is true, {@code otherwise} without any. */
    record Case(List<Branch> branches, Expr otherwise) implements Expr {
        public Case {
            branches = List.copyOf(branches);
        }

        @Override
        public Object eval(Object[] row) {
            for (Branch branch : branches) {
                if (Boolean.TRUE.equals(branch.condition().eval(row))) {
                    return branch.value().eval(row);
                }
            }
            return otherwise.eval(row);
        }
    }

    record Branch(Expr condition, Expr value) implements Serializable {}

    /** {@code number} as a {@link BigDecimal}, for an exact number. */
    static BigDecimal exact(Object number) {
        return number instanceof BigDecimal d ? d : BigDecimal.valueOf(((Number) number).longValue());
    }
}
