package io.fginc.legio.sql;

import java.util.List;
import java.util.OptionalInt;

/**
 * A step of a query as it will run, in the terms of the query: what {@link SqlDataset#plan} lists.
 *
 * <pre>{@code
 * for (SqlStep step : sql.query(query).plan()) {
 *     switch (step) {
 *         case SqlStep.Read read -> show("Read " + read.table() + " " + read.columns());
 *         case SqlStep.Filter filter -> show("Keep " + filter.conditions());
 *         case SqlStep.Join join -> show(join.type() + " JOIN " + join.equalities() + ", " + join.strategy());
 *         case SqlStep.Group group -> show("Group by " + group.keys() + ": " + group.aggregates());
 *         case SqlStep.GroupFilter having -> show("Keep the groups " + having.conditions());
 *         case SqlStep.Result result -> show("Result " + result.columns());
 *     }
 * }
 * }</pre>
 *
 * <p><b>Coverage.</b> These six kinds are all that a query can do. {@link LegioSql#query} refuses the rest
 * ({@code ORDER BY}, {@code LIMIT}, {@code DISTINCT}, {@code UNION}, subqueries, window functions...), so no plan leaves
 * a step out without saying so. An expression has no step of its own: it is shown by the step that uses it.
 *
 * <p><b>Expressions</b> are text close to SQL, for people to read, not to be parsed or run again. They name columns as
 * the tables declare them, after the name of the table when the query has several: {@code SUM(amount) >= 10},
 * {@code s.shop = c.id}. They show what is computed, which may be written otherwise than in the query:
 * {@code BETWEEN} is two comparisons, {@code NULLIF} is a {@code CASE}, and a conversion the query leaves out is a
 * {@code CAST}. A list of conditions is what a row must pass entirely; it is never empty in a filter. Each is a whole
 * condition, which may be an {@code OR}: put it in parentheses to join several with {@code AND}.
 */
public sealed interface SqlStep {

    /// The number of the stage that gives the rows of this step, as in the `explain()` of the
    /// [rows][SqlDataset#rows()]: a grouping gives its own in the stage after the one that reads its input.
    /// Not known for a query with a join, or that makes one group of all the rows: empty for all its steps.
    ///
    /// @return the number of the stage, or empty when it is not known for certain
    OptionalInt stage();

    /**
     * Reads a table, and tests the conditions that concern it alone, from {@code WHERE} or {@code ON}.
     *
     * <p>The source only uses {@code pushed} to give fewer rows: the cluster tests every condition on the rows it
     * receives, those of both lists. A condition the source is only given a weaker form of is in both: the weaker form in
     * {@code pushed}, the whole in {@code remaining}.
     *
     * @param table     the table, as the catalog names it
     * @param name      what the expressions of the plan call it: its alias in the query, else {@code table}
     * @param columns   the columns the query uses, in the order of the table: the only ones asked of a Parquet file or a
     *                  database; empty for a query that only counts rows
     * @param pushed    the conditions given to the source, or that give the keys to read in a map
     * @param remaining the conditions, or the part of them, that only the cluster tests
     */
    record Read(
            String table,
            String name,
            List<String> columns,
            List<String> pushed,
            List<String> remaining,
            OptionalInt stage)
            implements SqlStep {
        public Read {
            columns = List.copyOf(columns);
            pushed = List.copyOf(pushed);
            remaining = List.copyOf(remaining);
        }
    }

    /**
     * Keeps some rows of the previous step, on the cluster: the conditions of {@code WHERE} no single table can be tested
     * for before a join. The step may repeat a condition a {@link Read} has tested, when an outer join can bring back
     * rows that fail it.
     */
    record Filter(List<String> conditions, OptionalInt stage) implements SqlStep {
        public Filter {
            conditions = List.copyOf(conditions);
        }
    }

    /**
     * Joins the rows of two sides, each a table or a join of tables listed before.
     *
     * @param type       which rows without a match are kept
     * @param left       the {@linkplain Read#name names} of the tables on the left
     * @param right      the names of the tables on the right
     * @param equalities the equalities rows are matched by, left side first; at least one
     * @param conditions the other conditions of {@code ON} a pair must pass to match. Those a {@link Read} tests
     *                   are not repeated
     * @param strategy   how rows that match are brought together
     */
    record Join(
            JoinType type,
            List<String> left,
            List<String> right,
            List<String> equalities,
            List<String> conditions,
            JoinStrategy strategy,
            OptionalInt stage)
            implements SqlStep {
        public Join {
            left = List.copyOf(left);
            right = List.copyOf(right);
            equalities = List.copyOf(equalities);
            conditions = List.copyOf(conditions);
        }
    }

    /** The joins of SQL. */
    enum JoinType {
        /** Only rows that match. */
        INNER,
        /** The rows of the left side without a match too. */
        LEFT,
        /** The rows of the right side without a match too. */
        RIGHT,
        /** The rows of both sides without a match too. */
        FULL
    }

    /**
     * How a join brings rows that match together. A side is copied when it is expected to fit the
     * {@linkplain LegioSql#withBroadcastLimit limit}. If it turns out larger once read, the query runs again with
     * {@link #REDISTRIBUTE}, which a plan cannot tell beforehand.
     */
    enum JoinStrategy {
        /** The left side is copied to every member; the right side stays where it is read. */
        COPY_LEFT,
        /** The right side is copied to every member; the left side stays where it is read. */
        COPY_RIGHT,
        /** Both sides are sent across the cluster, by the values the join compares. */
        REDISTRIBUTE
    }

    /**
     * Makes one row of each group, first on the members that hold the rows, then once for each group.
     *
     * @param keys       the expressions of {@code GROUP BY}; empty when all the rows are one group
     * @param aggregates the functions computed for {@code SELECT} and {@code HAVING}, each once, such as {@code COUNT(*)}
     */
    record Group(List<String> keys, List<String> aggregates, OptionalInt stage) implements SqlStep {
        public Group {
            keys = List.copyOf(keys);
            aggregates = List.copyOf(aggregates);
        }
    }

    /** Keeps some groups: the conditions of {@code HAVING}. */
    record GroupFilter(List<String> conditions, OptionalInt stage) implements SqlStep {
        public GroupFilter {
            conditions = List.copyOf(conditions);
        }
    }

    /** Computes the columns of the result, in the order of {@code SELECT}. Always the last step. */
    record Result(List<ResultColumn> columns, OptionalInt stage) implements SqlStep {
        public Result {
            columns = List.copyOf(columns);
        }
    }

    /**
     * A column of the result.
     *
     * @param name       its name in the {@linkplain SqlDataset#schema schema}
     * @param expression what it holds
     */
    record ResultColumn(String name, String expression) {}
}
