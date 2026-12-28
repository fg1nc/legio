package io.fginc.legio.sql.internal.plan;

import io.fginc.legio.sql.SqlRefusedException;
import io.fginc.legio.sql.SqlType;
import io.fginc.legio.sql.internal.exec.Expr;
import io.fginc.legio.sql.internal.exec.JoinKey;
import java.util.ArrayList;
import java.util.List;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.util.ImmutableBitSet;

/**
 * What a join does with each part of its condition, and of the condition of the {@code WHERE} above it.
 *
 * <p>The {@code ON} of an outer join decides which rows match, not which are kept. A part is tested on one table before
 * the join only when it cannot fail: it would then see rows that match nothing.
 */
final class Joins {

    /** One table of the join. Expressions are on the fields of that table alone. */
    static final class Side {
        final int offset;
        final ImmutableBitSet fields;
        /** Whether its rows without a match are kept, with nulls for the other side. */
        final boolean preserved;

        final List<JoinKey.Part> keys = new ArrayList<>();
        /** The part of the {@code ON} that its rows must pass to match any. */
        final List<RexNode> on = new ArrayList<>();
        /**
         * The part of the {@code WHERE} its rows can be tested for first. It is tested {@link #after} too when the join
         * may complete the other side with nulls instead of a row dropped here.
         */
        final List<RexNode> where = new ArrayList<>();
        /** The fields read by {@link #keys}. */
        ImmutableBitSet read = ImmutableBitSet.of();

        private Side(int offset, int count, boolean preserved) {
            this.offset = offset;
            this.fields = ImmutableBitSet.range(offset, offset + count);
            this.preserved = preserved;
        }

        private boolean holds(RexNode node) {
            return fields.contains(bits(node));
        }

        private void key(RexNode node, SqlType.Kind as) {
            RexNode own = own(node);
            keys.add(new JoinKey.Part(Expressions.translate(own), as));
            read = read.union(bits(own));
        }

        /** Those of {@code all} that are of this side, as fields of this side. */
        List<Integer> own(ImmutableBitSet all) {
            return all.intersect(fields).asList().stream().map(f -> f - offset).toList();
        }

        /** {@code node}, which reads this side only, on the fields of this side. */
        private RexNode own(RexNode node) {
            return RexUtil.shift(node, -offset);
        }
    }

    final Side left;
    final Side right;
    /** The parts of the {@code ON} to test on each pair. */
    final List<RexNode> pairs = new ArrayList<>();
    /** The parts of the {@code WHERE} to test on the rows of the join. */
    final List<RexNode> after = new ArrayList<>();

    /**
     * @param where the conditions the rows of the join are tested for next
     * @throws SqlRefusedException without any equality between the tables
     */
    Joins(LogicalJoin join, List<RexNode> where) {
        JoinRelType type = join.getJoinType();
        int fields = join.getLeft().getRowType().getFieldCount();
        left = new Side(0, fields, type.generatesNullsOnRight());
        right = new Side(fields, join.getRight().getRowType().getFieldCount(), type.generatesNullsOnLeft());
        for (RexNode part : RelOptUtil.conjunctions(join.getCondition())) {
            on(part);
        }
        if (left.keys.isEmpty()) {
            throw new SqlRefusedException(
                    "Unsupported SQL: a join without an equality between a column of each table in ON. "
                            + Syntax.SUPPORTED);
        }
        for (RexNode part : where) {
            Side side = left.holds(part) ? left : right.holds(part) ? right : null;
            Side other = side == left ? right : left;
            Expr condition = Expressions.translate(part);
            if (side == null || !safe(condition)) {
                after.add(part);
            } else if (!other.preserved) {
                side.where.add(side.own(part));
            } else {
                // Without a row that fails the test, one of the other side may match nothing and come with nulls:
                // the test must drop those as well.
                after.add(part);
                if (!Boolean.TRUE.equals(condition.eval(new Object[fields + right.fields.cardinality()]))) {
                    side.where.add(side.own(part));
                }
            }
        }
    }

    private void on(RexNode part) {
        if (part.getKind() == SqlKind.EQUALS) {
            RexNode a = ((RexCall) part).getOperands().get(0);
            RexNode b = ((RexCall) part).getOperands().get(1);
            boolean read = !bits(a).isEmpty() && !bits(b).isEmpty();
            if (read && left.holds(a) && right.holds(b) || read && right.holds(a) && left.holds(b)) {
                Expressions.Equality equality = Expressions.equality(part);
                boolean straight = left.holds(a);
                left.key(straight ? equality.left() : equality.right(), equality.as());
                right.key(straight ? equality.right() : equality.left(), equality.as());
                return;
            }
        }
        boolean safe = safe(Expressions.translate(part));
        if (safe && left.holds(part)) {
            left.on.add(left.own(part));
        } else if (safe && right.holds(part)) {
            right.on.add(right.own(part));
        } else {
            pairs.add(part);
        }
    }

    /** Whether {@code condition} gives a result on any row, instead of failing on some, as a division does. */
    private static boolean safe(Expr condition) {
        return switch (condition) {
            case Expr.Column c -> true;
            case Expr.Constant c -> true;
            case Expr.Arithmetic a -> false;
            case Expr.Quotient q -> false;
            case Expr.Compare(var op, var as, Expr l, Expr r) -> safe(l) && safe(r);
            case Expr.Distinct(var as, Expr l, Expr r) -> safe(l) && safe(r);
            case Expr.And(List<Expr> parts) -> parts.stream().allMatch(Joins::safe);
            case Expr.Or(List<Expr> parts) -> parts.stream().allMatch(Joins::safe);
            case Expr.Not(Expr operand) -> safe(operand);
            case Expr.IsNull(Expr operand) -> safe(operand);
            case Expr.Is(var value, Expr operand) -> safe(operand);
            case Expr.Widen(var to, Expr operand) -> safe(operand);
            case Expr.Case(List<Expr.Branch> branches, Expr otherwise) ->
                safe(otherwise) && branches.stream().allMatch(b -> safe(b.condition()) && safe(b.value()));
        };
    }

    static ImmutableBitSet bits(RexNode node) {
        return RelOptUtil.InputFinder.bits(node);
    }

    static ImmutableBitSet bits(List<RexNode> nodes) {
        return RelOptUtil.InputFinder.bits(nodes, null);
    }

    /** All of {@code nodes}, {@code null} without any. */
    static Expr all(List<RexNode> nodes) {
        List<Expr> parts = new ArrayList<>();
        for (RexNode node : nodes) {
            Expr part = Expressions.translate(node);
            if (part instanceof Expr.And(List<Expr> inner)) {
                parts.addAll(inner);
            } else {
                parts.add(part);
            }
        }
        return parts.isEmpty() ? null : parts.size() == 1 ? parts.getFirst() : new Expr.And(parts);
    }
}
