package io.fginc.legio.sql;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.internal.exec.First;
import java.util.List;

/**
 * The result of a query: rows not computed yet, and what their columns are.
 *
 * <pre>{@code
 * SqlDataset totals = sql.query("SELECT city, SUM(amount) AS total FROM sales GROUP BY city");
 * totals.schema();            // city VARCHAR, total DECIMAL(38, 2)
 * totals.plan();              // reads sales, groups them by city, gives the two columns
 * totals.rows().collect();    // runs the query
 * }</pre>
 *
 * <p>The schema is that of the query, not of its rows: it is known before any job runs, and the same when there is no
 * row. It can declare a table that holds this result, such as a map {@linkplain LegioSql#withMap of rows}.
 *
 * <p>Immutable, and the rows are computed again by each action, unless they are {@linkplain Dataset#cache cached}.
 */
public final class SqlDataset {

    private final SqlSchema schema;
    private final Dataset<Row> rows;
    private final List<SqlStep> plan;
    private final boolean stoppable;

    SqlDataset(SqlSchema schema, Dataset<Row> rows, List<SqlStep> plan, boolean stoppable) {
        this.stoppable = stoppable;
        this.schema = schema;
        this.rows = rows;
        this.plan = List.copyOf(plan);
    }

    /// The columns of the result, in the order of the `SELECT`. Runs nothing.
    ///
    /// @return the name of each column, and the type of its values
    public SqlSchema schema() {
        return schema;
    }

    /// The rows of the result, whose columns are those of [#schema()], in the same order. The rows come in no
    /// particular order.
    ///
    /// @return a dataset that runs the query when an action asks for its rows
    public Dataset<Row> rows() {
        return rows;
    }

    /// [#rows()] for a reader that stops after `limit` of them, such as a page of results: its first `limit` rows
    /// are the same, and the tasks do not compute most of the others.
    ///
    /// ```java
    /// List<Row> page = result.rows(50).take(50);
    /// ```
    ///
    /// Each task stops after `limit` rows, so there can be more in all: the reader still has to stop. A row left out is
    /// not checked against the schema of its table. A query that groups, or computes something that can fail, such as a
    /// division, gives all its rows: a failure is never hidden.
    ///
    /// @param limit most rows the reader takes, at least 1
    /// @return a dataset that starts with the same rows as [#rows()]
    /// @throws IllegalArgumentException when `limit` is less than 1
    public Dataset<Row> rows(long limit) {
        if (limit < 1) throw new IllegalArgumentException("At least one row: " + limit);
        return stoppable ? rows.mapPartitions(new First(limit)) : rows;
    }

    /// What the query does to give [#rows()], step by step, in the terms of the query. Runs nothing: the
    /// steps were decided with the rows, by [LegioSql#query].
    ///
    /// The steps go from the tables to the result, which is the last one. Each works on the rows of the step
    /// before, but a [SqlStep.Join], which names its tables, and a [SqlStep.Read], which starts from a
    /// table. For the tasks of the cluster, see `rows().explain()`.
    ///
    /// @return the steps, all of them
    public List<SqlStep> plan() {
        return plan;
    }

    /** The schema. */
    @Override
    public String toString() {
        return "SqlDataset" + schema.columns();
    }
}
