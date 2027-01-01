package io.fginc.legio.sql;

import io.fginc.legio.dataset.api.BroadcastLimit;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.sql.internal.plan.ParquetCheck;
import io.fginc.legio.sql.internal.plan.SqlPlanner;
import io.fginc.legio.sql.internal.plan.Table;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * SQL queries on tables of files, databases and maps, run by the dataset engine.
 *
 * <pre>{@code
 * LegioSql sql = LegioSql.on(Datasets.on(legio))
 *         .withTable("sales", ParquetSource.of("legio:/data/sales")) // columns read from the files
 *         .withMap("clients", clientSchema, "clients");
 *
 * SqlDataset large = sql.query("SELECT id, amount * 2 AS twice FROM sales WHERE city = 'Lyon'");
 * List<Row> rows = large.rows().collect();
 * }</pre>
 *
 * <p>This version runs {@code SELECT} expressions {@code FROM} tables {@code WHERE} a condition, with joins on
 * equalities, {@code GROUP BY}, {@code HAVING} and the aggregates {@code COUNT}, {@code SUM}, {@code AVG},
 * {@code MIN} and {@code MAX}. Anything else is refused by {@link #query(String)} with a {@link SqlRefusedException},
 * before any task starts.
 *
 * <p><b>Joins.</b> Both tables are shuffled by the columns they are joined on, unless one is small enough to be copied to
 * every member: see {@link #withBroadcastLimit}. {@link io.fginc.legio.dataset.api.Dataset#explain()} of its rows says which was chosen.
 *
 * <p>The query is planned on the member that calls {@link #query(String)}. The members that run its tasks need
 * this module on their class path, but not Calcite.
 *
 * <p>Immutable: {@code with} methods return a new catalog. Threads can share one.
 */
public final class LegioSql {

    private final Datasets datasets;
    /** By name in lower case, in the order declared. */
    private final Map<String, Table> tables;

    private final long broadcastLimit;

    private LegioSql(Datasets datasets, Map<String, Table> tables, long broadcastLimit) {
        this.datasets = datasets;
        this.tables = tables;
        this.broadcastLimit = broadcastLimit;
    }

    /// Queries that run as jobs of `datasets`, without any table yet.
    ///
    /// @param datasets where the queries run, such as `Datasets.on(legio)`
    /// @return an empty catalog
    public static LegioSql on(Datasets datasets) {
        return new LegioSql(
                Objects.requireNonNull(datasets, "datasets").requiring(SqlCapability.CAPABILITY),
                Map.of(),
                BroadcastLimit.DEFAULT.maxBytes());
    }

    /// Adds a table made of Parquet files, whose columns and types are read from the files.
    ///
    /// The footer of every file is read now, once. The schema then stays the same: each query reads the
    /// footers again, refuses a file where a column is missing or has values its type cannot hold, and
    /// ignores added columns.
    ///
    /// Every column of the files must have a [SqlType]. `TIME`, `TIMESTAMP`, unsigned integers, bytes, lists,
    /// maps, structures and decimals of more than [SqlType#MAX_PRECISION] digits have none: choose the other
    /// columns with [ParquetSource#columns], as `ParquetSource.of(location).columns("id", "city")`. The
    /// schema is then made of these columns only, in this order. A `FLOAT` is a [SqlType#DOUBLE] for queries.
    ///
    /// @param name name of the table in queries, in any case
    /// @param source the files, at least one, with the same columns of the same types
    /// @return a catalog with this table too
    /// @throws SqlRefusedException when there is no file, one cannot be read, a column has no SQL type or not
    ///     the same in every file, two names differ only by their case, or `source` selects no column
    /// @throws IllegalArgumentException when the catalog already has a table of this name
    public LegioSql withTable(String name, ParquetSource source) {
        Objects.requireNonNull(name, "name");
        datasets.requireLocal(Objects.requireNonNull(source, "source").localRequirements());
        return withTable(name, ParquetCheck.schema(name, source), source);
    }

    /// Adds a table read from files or a database. The conditions the source can apply reach it as filters.
    ///
    /// The schema must say what the rows hold. Of a [ParquetSource], each query
    /// first reads the footer of every file, and refuses a declared column of another type, or one the
    /// reader gives as a raw number: `TIME`, `TIMESTAMP` and unsigned integers. A
    /// `DECIMAL` can be declared with more digits than the file has, not with fewer.
    ///
    /// @param name name of the table in queries, in any case
    /// @param schema the columns queries can use
    /// @param source where each query reads the rows
    /// @return a catalog with this table too
    /// @throws IllegalArgumentException when the catalog already has a table of this name
    public LegioSql withTable(String name, SqlSchema schema, DataSource<Row, ?> source) {
        return with(new Table(name, schema, new Table.Source(Objects.requireNonNull(source, "source"))));
    }

    /// Adds a table made of the scalar entries of a map, one row per key. A query that asks for some keys,
    /// by `=` or `IN`, reads these entries alone when the key is a text, a date or a double. Other numbers
    /// can be keys in several classes, so the query then reads the whole map.
    ///
    /// @param name SQL table name
    /// @param schema two columns in key, value order
    /// @param map name of the map
    /// @return the planner with this table
    public LegioSql withMapEntries(String name, SqlSchema schema, String map) {
        if (schema.columns().size() != 2) throw new IllegalArgumentException("Expected key and value columns");
        return with(new Table(name, schema, new Table.MapEntries(Objects.requireNonNull(map, "map"))));
    }

    /// Adds a table made of the values of a map, each a [Row]. The keys of the map are not a column.
    ///
    /// @param name name of the table in queries, in any case
    /// @param schema the columns queries can use
    /// @param map name of the map
    /// @return a catalog with this table too
    /// @throws IllegalArgumentException when the catalog already has a table of this name
    public LegioSql withMap(String name, SqlSchema schema, String map) {
        return with(new Table(name, schema, new Table.MapValues(Objects.requireNonNull(map, "map"), null)));
    }

    /// Like [#withMap(String, SqlSchema, String)], for a map whose rows repeat their key in column `key`. A
    /// query that asks for some values of that column, by `=` or `IN`, then reads these entries alone
    /// instead of the whole map.
    ///
    /// Each row must hold the very key of its entry, in the Java class [SqlType] gives for results: an
    /// `INTEGER` is an `Integer`, a `BIGINT` a `Long`, a `DECIMAL` has the scale of the column. Nothing
    /// checks it: a row under another key, or under `1L` for an `INTEGER`, is missing from the queries that
    /// look for its key.
    ///
    /// @param name name of the table in queries, in any case
    /// @param schema the columns queries can use
    /// @param map name of the map
    /// @param key name of the column that holds the key
    /// @return a catalog with this table too
    /// @throws IllegalArgumentException when the schema has no such column, or the catalog already has a
    ///     table of this name
    public LegioSql withMap(String name, SqlSchema schema, String map, String key) {
        Objects.requireNonNull(key, "key");
        if (schema.columns().stream().noneMatch(c -> c.name().equals(key))) {
            throw new IllegalArgumentException("No column '" + key + "'");
        }
        return with(new Table(name, schema, new Table.MapValues(Objects.requireNonNull(map, "map"), key)));
    }

    private LegioSql with(Table table) {
        Map<String, Table> more = new LinkedHashMap<>(tables);
        if (more.putIfAbsent(table.name().toLowerCase(Locale.ROOT), table) != null) {
            throw new IllegalArgumentException("Table '" + table.name() + "' twice");
        }
        return new LegioSql(datasets, more, broadcastLimit);
    }

    /// How large a table can be to be copied to every member, so that the table joined to it is not shuffled.
    /// 16 MiB by default.
    ///
    /// The size counted is that of the rows and columns the join needs, as they are sent. A query expects a
    /// table to fit when it is made of Parquet files, from the number of rows in their footers and the types
    /// of the columns: a text counts for 40 bytes, and a condition for nothing. The size of a map, of another
    /// source or of another join is not known: these are never copied, but a copied table can be joined to
    /// them. Never copied either are a table whose rows without a match are kept, and any table of an outer
    /// join whose `ON` compares both tables other than by equality.
    ///
    /// The copy is made only once its size is known for certain. If it is over the limit, the query runs
    /// again with all its tables shuffled: the result is the same, a table read for nothing is lost.
    ///
    /// @param maxBytes most bytes of a copied table, up to [BroadcastLimit#MAX_BYTES]; 0 to always shuffle
    /// both
    /// @return a catalog whose queries follow this limit
    /// @throws IllegalArgumentException if `maxBytes` is out of range
    public LegioSql withBroadcastLimit(long maxBytes) {
        if (maxBytes != 0) {
            BroadcastLimit.bytes(maxBytes);
        }
        return new LegioSql(datasets, tables, maxBytes);
    }

    /// Plans `sql`, which runs when an action asks for the [rows][SqlDataset#rows()] of the result.
    ///
    /// A result column is named by its alias, else by the column it is; an expression without alias gets a
    /// generated name, `EXPR$0` and so on. The rows come in no particular order. A value the query cannot
    /// compute exactly (an integer that overflows, a division by zero, a row that does not match the schema)
    /// fails the job.
    ///
    /// @param sql one query, without a final semicolon
    /// @return the columns of the result, and its rows, not computed yet
    /// @throws SqlRefusedException when the query is not valid or not supported
    public SqlDataset query(String sql) {
        return query(sql, List.of());
    }

    /// The types of positional parameters in direct comparisons to columns in the WHERE clause.
    /// Full validation of the query takes place in [#query(String, List)].
    ///
    /// @param sql a SELECT statement, for example `SELECT id FROM orders WHERE city = ? AND amount > ?`
    /// @return one type per marker, in SQL order
    /// @throws SqlRefusedException for unsupported syntax or a parameter with no unambiguous type
    public List<SqlType> parameterTypes(String sql) {
        return SqlPlanner.parameterTypes(tables.values(), Objects.requireNonNull(sql, "sql"));
    }

    /// Like [#query(String)], with positional values bound to literal nodes before planning.
    /// Each marker must be compared directly to a column in WHERE with `=`, `<>`, `<`, `<=`, `>`, `>=`
    /// or `IS [NOT] DISTINCT FROM`. A null element denotes SQL NULL. Doubles must be finite,
    /// dates have years 1 to 9999 and decimals a scale between -38 and 38 and an exact fit.
    ///
    /// @param sql one SELECT statement
    /// @param parameters values in [#parameterTypes(String)] order, each of the Java result type in [SqlType]
    /// @return the columns and rows of the result, not computed yet
    /// @throws SqlRefusedException if the syntax, number of values or their types do not match
    public SqlDataset query(String sql, List<?> parameters) {
        SqlPlanner.Result result = SqlPlanner.plan(
                datasets,
                tables.values(),
                broadcastLimit,
                Objects.requireNonNull(sql, "sql"),
                Objects.requireNonNull(parameters, "parameters"));
        return new SqlDataset(result.schema(), result.rows(), result.steps(), result.stoppable());
    }
}
