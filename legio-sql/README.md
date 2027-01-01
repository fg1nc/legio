<!-- Keep in sync with README.fr.md. -->

# legio-sql

[Français](README.fr.md)

SQL queries on Legio datasets (JPMS module `io.fginc.legio.sql`). [Apache Calcite](https://calcite.apache.org/)
parses the query, checks the names and the types, then derives a relational plan. Legio translates this plan into
[Dataset](../docs/reference/datasets.md#datasets) operations, which run on the cluster.

To prepare a query remotely, install `legio-sql` and
[`legio-dataset-client`](../legio-dataset-client/README.md) on the requester.
Use `LegioSql.on(DatasetClient.connect(node))`. The client plans with
Calcite and tracks the plan that runs on the cluster.

Add `legio-sql` and [`legio-dataset`](../legio-dataset/README.md#place-a-stage)
to the SQL executors. Enable `service(Datasets.SERVICE)`
to announce `dataset.sql@1` there. In this example, the member that prepares the
query and the executors that read the sales also need
[`legio-files`](../legio-files/README.md) and `service(LegioFiles.SERVICE)`.
The SQL module brings the Parquet connector.

```java
SqlSchema orderSchema = SqlSchema.of(
        new SqlColumn("id", SqlType.BIGINT),
        new SqlColumn("city", SqlType.VARCHAR));

LegioSql sql = LegioSql.on(Datasets.on(node))
        .withTable("sales", ParquetSource.of("legio:/data/sales"))   // columns read from the files
        .withMap("orders", orderSchema, "orders");                   // map whose values are Row objects

SqlDataset large = sql.query("""
        SELECT id, amount * 2 AS twice
        FROM sales
        WHERE city = 'Lyon' AND amount > 100
        """);
large.schema();                             // id BIGINT, twice DOUBLE
List<Row> rows = large.rows().collect();
```

`query` reads the query and translates it on the calling member. The result has three parts:

- `schema()` gives the name and the [type](#types-and-values) of each column, in the order of the `SELECT`. It starts no
  job and stays known when the result has no row.
- `plan()` gives the [steps of the query](#plan-of-a-query), with the names of its tables and columns, without starting
  a job.
- `rows()` is an ordinary `Dataset<Row>`. An action (`collect`, `count`, `write`…) starts its computation.

`rows().explain()` shows the tasks of the cluster: the columns read from the Parquet files, what
each source filters itself and the number of keys read when a map is not read whole.

To show only the first rows, give their number: `large.rows(50).take(50)`. Each task then stops after
50 rows, and these first 50 rows are those of `rows()`. A query that aggregates, or with a computation that can fail such as
a division, computes all its rows: no error is hidden.

A `LegioSql` catalog is immutable, so threads can share it.

To compare a column with a value in `WHERE`, pass the positional parameters separately.
`sql.parameterTypes(text)` gives the expected type of each marker, in order. The planner binds
the values in the SQL tree, without inserting them into the text.

```java
SqlDataset rowsInCity = sql.query("SELECT id FROM orders WHERE city = ?", List.of("Lyon"));
```

Use the schema to declare a table that holds this result, without copying its columns by hand:

```java
SqlDataset totals = sql.query("SELECT city, SUM(amount) AS total FROM sales GROUP BY city");
totals.rows().keyBy(row -> row.get("city")).saveToMap("totals");
LegioSql withTotals = sql.withMap("totals", totals.schema(), "totals");
```

A row without a key (here, a `NULL` city) makes the write to a map fail: exclude it in the query.

To keep a result as Parquet, write its rows, with the columns of the query:

```java
sql.query("SELECT city, SUM(price) AS total FROM sales GROUP BY city")      // price DECIMAL(12, 2)
        .rows()
        .write(ParquetSink.to("legio:/data/totals", ParquetSchema.of(
                ParquetSchema.optional("city", ParquetType.STRING),
                ParquetSchema.optionalDecimal("total", 38, 2))));
```

## Accepted SQL

One query `SELECT … FROM a_table [JOIN …] [WHERE …] [GROUP BY …] [HAVING …]`. Any other syntax throws
a `SqlRefusedException` in `query`, before any task starts. `line()` and `column()` give the place in the
query, when it is known.

| Element | Accepted |
|---|---|
| Columns | `*`, `t.*`, expressions, aliases, table aliases. Names are not case-sensitive. |
| Joins | `[INNER] JOIN`, `LEFT JOIN`, `RIGHT JOIN`, `FULL JOIN`, with `ON` and at least one equality. Several tables, or the same one twice with aliases. |
| Comparisons | `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN (list)`, `IS [NOT] DISTINCT FROM` |
| Logic | `AND`, `OR`, `NOT`, `IS [NOT] NULL`, `IS [NOT] TRUE`, `IS [NOT] FALSE` |
| Aggregates | `COUNT(*)`, `COUNT(x)`, `SUM(x)`, `AVG(x)`, `MIN(x)`, `MAX(x)`, with or without `GROUP BY`, and in `HAVING` |
| Computation | `+`, `-`, `*`, `/`, sign, `CASE`, `COALESCE`, `NULLIF`, `CAST` to a wider type |
| Literals | numbers, text, booleans, `DATE '2026-12-24'` |

**Refused:** joins without an equality (`CROSS JOIN`, comma), `USING` and `NATURAL`, subqueries, `DISTINCT` (in an
aggregate too), `FILTER`, `ROLLUP`, `CUBE` and `GROUPING SETS`, the other aggregates, `ORDER BY`, `LIMIT`, `UNION`,
`WITH`, window functions, modulo, `LIKE`, `||` and the other functions, conversion of a text, conversion that reduces
precision, times and timestamps, writes and DDL. A `?` parameter is refused when the query comes without its values:
give them with `query(text, parameters)`. A query exceeds the limit beyond 100,000 characters or
64 levels of nested expressions.

Write a reserved SQL word (`day`, `value`, `next`, `measure`…) between double quotes: `SELECT "day" FROM t`.
`GROUP BY` takes columns, expressions, the position of a result column (`GROUP BY 1`) or its alias, with
the rules of PostgreSQL. If a column of the table has the same name as the alias, the column wins. An alias is
recognized only on its own, not in an expression, and never in `HAVING`. A position is refused next to `*`.

Two columns of the result cannot have the same name, ignoring case: name the columns instead of using `*` when
two joined tables share one. An expression without an alias is called
`EXPR$0`, `EXPR$1`… An empty name is refused.

## Types and values

| `SqlType` | Value in the results | Values accepted in the rows |
|---|---|---|
| `BOOLEAN` | `Boolean` | `Boolean` |
| `INTEGER`, `BIGINT` | `Integer`, `Long` | any exact whole number that fits in the type |
| `DOUBLE` | `Double` | `Double`, `Float` |
| `decimal(p, s)`, 38 digits at most | `BigDecimal` | any exact number that fits in the type without rounding |
| `VARCHAR` | `String` | `String` |
| `DATE` | `LocalDate` | `LocalDate` |

All columns accept `NULL`. The following rules prevent a wrong result:

- **Three-valued logic.** A comparison with `NULL` is unknown, and `WHERE` keeps only the rows for which the
  condition is true. The tests compare each operator with DuckDB on the same rows.
- **Numbers.** Integers and decimals are compared and computed exactly. As soon as a `DOUBLE` is involved,
  the operation is done in `DOUBLE`. `NaN` is equal to itself and greater than any other number, as in
  PostgreSQL and DuckDB. `0.0` and `-0.0` are equal.
- **Overflow.** An integer or a decimal that overflows makes the job fail. A decimal type of more than 38 digits is
  refused before execution.
- **Division.** Between integers, it truncates toward zero as in PostgreSQL: `7 / 2` gives 3 and `-7 / 2` gives -3. As
  soon as a `DECIMAL` is involved, the quotient is a [rounded decimal](#division-of-decimals). A division by zero makes
  the job fail, in `DOUBLE` too.
- **`REAL`.** The value is widened to `DOUBLE`. So `0.1` in `REAL` differs from the literal `0.1`.
- **Text.** Compared by Unicode code point, without collation, whatever the collation of the database read.
- **Different types.** Comparing a text and a number is refused.
- **Wrong schema.** A row that is read and contradicts the schema makes the job fail, with the name of the column and
  without the value. A row that the database or the file has already excluded, or that the [read by key](#read-a-map-by-key) of a
  map leaves aside, is not checked: the schema must describe the real types.

### Joins

```sql
SELECT c.name, COUNT(o.id) AS orders, SUM(o.amount) AS total
FROM clients c LEFT JOIN orders o ON o.client = c.id AND o.amount > 0
GROUP BY c.name
```

- **Equality required.** The `ON` contains at least one equality between a value of each table, connected to the rest by
  `AND`. It accepts several of them, and expressions such as `a.x + 1 = b.y`.
- **Keys.** A `NULL` key matches nothing. `1`, `1.0` and `1.00` match each other, whatever the numeric
  type. A `DOUBLE` is compared in `DOUBLE`, as in a `WHERE`. Duplicate keys give all the pairs.
- **`ON` and `WHERE`.** An outer join keeps the rows without a match: another condition of the `ON` decides
  what matches, never what is kept. Those of the `WHERE` apply to the rows obtained.
- **Filter early.** A condition on a single table filters it before the join, and can reach its source, when the
  result stays the same. This is the case for a `JOIN`, unless the condition can fail, like a division. The `WHERE`
  of a `LEFT JOIN` also filters the right table if it excludes the rows without a match: `o.amount > 0` does,
  `o.id IS NULL` does not.

**Small table copied.** A small table is copied to each member, and the other one is read where it is, without being
redistributed. The choice is automatic, with an identical result:

- **When.** The table comes from Parquet files and must not exceed 16 MiB. The estimate starts from the number of rows in the
  files and the types of the needed columns. A text counts for 40 bytes in it, and a condition for nothing. If both tables
  fit, the smaller one is copied.
- **Never copied.** A map, a JDBC database, a custom source or the result of another join, because their size is not
  known in advance. Nor a table whose rows are all kept: the left one of a
  `LEFT JOIN`, both of a `FULL JOIN`. An outer join whose `ON` compares the two tables by something other than
  equality always redistributes.
- **Wrong estimate.** The exact size is checked before the copy. Beyond the limit, the query starts again by
  redistributing both tables. It succeeds, but the small table was read for nothing. The member that started the query
  must still be there. See the [limits](#limits).
- **See the choice.** `strategy()` of the `Join` step of the [plan](#plan-of-a-query). `rows().explain()`, for its part, shows
  `broadcast join` or `join of shuffles`.
- **Tune.** `sql.withBroadcastLimit(64L << 20)` changes the limit, `sql.withBroadcastLimit(0)` turns the copy off. Each
  member keeps on its heap one copy per join and per running query.

Otherwise, both tables are redistributed by key, including two maps with the same key. Only the needed columns travel
in both cases.

**Memory of a redistribution.** For each key, a member keeps in memory all the rows of the left table (right for a
`RIGHT JOIN`) that carry it. A very frequent key can therefore fill the heap: for a `JOIN`, write on the right the table
where it is the most frequent. An outer join whose `ON` compares the two tables by something other than equality keeps
the rows of both tables for each key, and redistributes the rows twice.

### Division of decimals

A quotient with at least one `DECIMAL` and no `DOUBLE` is a `DECIMAL(38, e)`, rounded to the nearest, with halves
rounded away from zero. `e` is 16, or the scale of the more precise of the two numbers if it is larger and the integer
part keeps its place: `1 / 3.0` gives `0.3333333333333333`. A quotient whose integer part does not fit makes
the job fail, beyond 22 digits when `e` is 16.

PostgreSQL rounds in the same way but chooses the scale for each value, to keep at least 16 significant
digits. Here, the scale depends only on the types, hence three differences:

- `1 / 3.0` has 16 decimal places instead of 20, and `100000 / 3.0` has 16 instead of 12.
- A very small quotient keeps fewer significant digits, and gives 0 below 0.00000000000000005.
- A very large quotient fails, whereas PostgreSQL computes it.

In the last two cases, `CAST(a AS DOUBLE) / b` keeps about 16 significant digits.

### Aggregates

| Aggregate | `INTEGER` | `BIGINT` | `DECIMAL(p, s)` | `DOUBLE` |
|---|---|---|---|---|
| `COUNT` | `BIGINT` | `BIGINT` | `BIGINT` | `BIGINT` |
| `SUM` | `BIGINT` | `DECIMAL(38, 0)` | `DECIMAL(38, s)` | `DOUBLE` |
| `AVG` | `DECIMAL(38, 16)` | `DECIMAL(38, 16)` | `DECIMAL(38, e)` | `DOUBLE` |
| `MIN`, `MAX` | type of the argument | type of the argument | type of the argument | type of the argument |

`e` is `s`, and at least 16. It decreases if the integer part needs the room, without going below `s`. `COUNT`,
`MIN` and `MAX` also accept texts, dates and booleans.

- **`NULL`.** The aggregates ignore `NULL` values, except `COUNT(*)`. Without any value, `COUNT` gives 0 and the others
  `NULL`. The `NULL` values of a `GROUP BY` key form a single group.
- **Without `GROUP BY`.** The result always has one row, even on an empty table.
- **Equal keys.** `1.0` and `1.00`, `0.0` and `-0.0`, and all the `NaN` values each form a single group.
- **Exactness.** The sum of exact numbers is exact, and the average is rounded once, to the nearest, with halves
  rounded away from zero. A sum that does not fit in its type makes the job fail, even in `DOUBLE`. Sums of
  `DOUBLE` depend on the order of the additions in their last digits.

Each member aggregates its rows before sending them: the network carries one state per group and per partition.

## Sources

- **Parquet, schema read from the files.** `withTable(name, source)` reads the footer of each file once and derives the
  columns from it. It fails at once if there is no file, if one of them is unreadable, or if the files do not have the same
  columns and the same types. It also refuses a column without a [SQL type](#types-and-values) (time, timestamp, unsigned
  integer, binary, list, map, struct, decimal of more than 38 digits) and two names that differ only by case. The
  message names the columns; choose the others with `ParquetSource.columns`:

    ```java
    sql.withTable("events", ParquetSource.of("legio:/data/events").columns("id", "city"))
    ```

    Only the chosen columns then form the schema, in this order. It does not change afterwards: a column added to the
    files is ignored until the table is declared again.

- **Parquet, declared schema.** `withTable(name, schema, source)` avoids this read and ignores the undeclared columns.
  A decimal can be declared with more digits than the file, never with fewer, before or after the decimal point.
- **Parquet, at each query.** `query` first reads the footer of each file and refuses a declared column that is absent or of another
  type. The [Parquet reader](../legio-dataset-parquet/README.md) returns a time, a timestamp, a UUID or an unsigned integer
  in its raw form, and does not read lists, maps and structs: these columns are refused. Only the columns the query needs
  are read, even if the `ParquetSource` asks for others. `COUNT(*)` reads the smallest one. The query reads the checked
  files: a file added later is ignored. This check does not apply to a custom source that wraps a
  `ParquetSource`.
- **JDBC.** `JdbcSource` accepts decimals and dates. The database sends only the columns the query needs and receives
  part of the condition as parameters. `query` does not connect to the database: a column declared with a type other than
  its own makes the query fail only if one of its values is read. Declare its real types.
- **Map.** `withMap` reads the `Row` values of a distributed map. The key is not a column: copy it into the
  row if the query needs it, and [say which column holds it](#read-a-map-by-key).
- **Map of simple values.** `withMapEntries` gives one row per entry: one column for the key, one for the value.
- **Map, columns declared for the whole cluster.** `SqlMaps.of(legio).declare("clients", schema)` shares the columns of a map
  with all members. [SQL Studio](../legio-console/README.md#sql-studio) then offers it as a table, and
  `SqlMaps.of(legio).schema("clients")` returns the schema to give to `withMap`. By default, repeat the declaration at each startup.
  The [persistent catalog](../legio-server/README.md#managed-tables-and-writes) finds the definitions again on disk. The declaration does not
  check the rows: a query fails on a row that does not match it.
- **CSV and custom sources.** Any `DataSource<Row, ?>` is suitable if its rows have the declared types.

### Load a Parquet file or query it directly

Several nodes can read the same file. With `byRowGroup()`, each row group is read by one task. Without this
option, or if the file has only one group, a single node reads it whole. The result is then loaded into a map:

```java
LegioSql file = LegioSql.on(Datasets.on(node))
        .withTable("sales_file", ParquetSource.of("legio:/data/sales.parquet").byRowGroup());
SqlDataset sales = file.query("SELECT id, city, amount FROM sales_file");
sales.rows().keyBy(row -> row.get("id")).saveToMap("sales");        // rows spread between the nodes

SqlDataset summary = LegioSql.on(Datasets.on(node))
        .withMap("sales", sales.schema(), "sales")                  // columns found in the file
        .query("""
                SELECT city, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS average
                FROM sales
                GROUP BY city
                """);
```

- **Load** if several queries use the same data. The data is then in memory, and each node aggregates the rows
  it holds. The key must be unique: two rows with the same key leave only one.
- **Query the file** for a single query, or if the data does not fit in the memory of the cluster.

The read is spread between the nodes, but a task does not necessarily run on the node that stores the file.
The [`sql-parquet`](../docs/examples/demos.md#sql-summary-of-a-parquet-file) demo shows both ways on three nodes:
`./gradlew demo -Pdemo=sql-parquet`.

### Filters applied by the source

The condition is always evaluated again on the rows read. The source receives only the part of it that it cannot get
wrong, between a column and a literal of the same kind:

| Condition | Parquet | JDBC | Custom source |
|---|---|---|---|
| Number: `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `[NOT] IN` | yes | yes | yes |
| Text: `=`, `IN` | yes | yes | yes |
| Text: `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `NOT IN` | yes | no, the order depends on the collation | no |
| Date | yes | yes | no |
| `IS NULL`, `IS NOT NULL` | yes | yes | yes, except `IS NULL` on a date |
| Boolean, computation, comparison of two columns, `IS [NOT] DISTINCT FROM`, `IS [NOT] TRUE` | no | no | no |

`AND` passes on the parts that are possible, `OR` only if all of them are. `NOT` follows the same rules.

A Parquet file then skips the row groups that their statistics exclude. Decimals stored as bytes have no reliable
statistics, and `>`, `>=` or `<>` on a `DOUBLE` skips no group, because a `NaN` can hide in it. The effect
depends on how the files are sorted: a condition on a column without an order reads all the groups.

`JdbcSource` can pass to the database a condition [wider](../legio-dataset-jdbc/README.md) than the one it received.

### Read a map by key

A query scans the whole map and tests the condition on each row. It reads only the requested entries when the
condition gives their key:

```java
LegioSql orders = LegioSql.on(Datasets.on(node))
        .withMap("orders", orderSchema, "orders", "id");            // id holds the key of the map
orders.query("SELECT city FROM orders WHERE id IN (?, ?)", List.of(12L, 40L));
```

- **Conditions.** `key = value`, `key IN (…)`, or several of them joined by `OR`, alone or with other conditions through `AND`.
  The chosen condition is in `pushed` of the `Read` step of the [plan](#plan-of-a-query). All of them are still tested on the
  rows read.
- **The column holds the exact key**, in the Java class of the [type](#types-and-values): `Long` for a `BIGINT`,
  `Integer` for an `INTEGER`, a `BigDecimal` at the scale of the column for a `DECIMAL`. Nothing checks it: a row
  stored under another key is missing from the result.
- **Managed tables.** The primary key is recognized by the [JDBC service](../legio-jdbc-server/README.md) and by SQL Studio,
  with nothing to declare.
- **`withMapEntries`.** The key is known if its column is a text, a date or a `DOUBLE`. An exact number has several
  possible forms as a key (`5`, `5L`, `5.00`): the map is then scanned.
- **Otherwise, the whole map is read**: range of keys, `BOOLEAN` key, key compared with a `DOUBLE` when it is not one,
  condition that contains a computation that can fail. The indexes of a map do not serve SQL: they do not cover the
  columns of a `Row`.

## Dependencies and members

Calcite adds 45 jars and 29.2 MB to the member that calls `query`. `legio-core` keeps zero dependencies. The tasks
use only `legio-sql` and the source. A member that executes without planning can therefore exclude
`org.apache.calcite` from its dependencies:

```kotlin
implementation("io.fginc.legio:legio-sql:VERSION") { exclude(group = "org.apache.calcite") }
```

On the module path, add `--add-modules com.fasterxml.jackson.databind`: Calcite is not a JPMS module and
does not declare this dependency. A member without Calcite must use the classpath.

## Plan of a query

`plan()` gives the list of steps, from the tables to the result. These are the steps that `rows()` will run: they are
recorded at the moment each operation is chosen.

```java
for (SqlStep step : sql.query("""
        SELECT city, COUNT(*) AS n, SUM(amount) AS total
        FROM sales
        WHERE amount > 5 AND id + 1 > 3
        GROUP BY city
        HAVING SUM(amount) >= 10
        """).plan()) {
    switch (step) {
        case SqlStep.Read read -> …        // sales; columns id, city, amount; amount > 5 at the source, id + 1 > 3 afterwards
        case SqlStep.Group group -> …      // key city; COUNT(*), SUM(amount)
        case SqlStep.GroupFilter having -> … // SUM(amount) >= 10
        case SqlStep.Result result -> …    // city, n = COUNT(*), total = SUM(amount)
        case SqlStep.Join join -> …
        case SqlStep.Filter filter -> …
    }
}
```

| Step | Content |
|---|---|
| `Read` | The table, its name in the query, the columns read, the conditions passed to the source (`pushed`) and those that only the cluster tests (`remaining`) |
| `Join` | The type, the tables on each side, the equalities, the other conditions of the `ON`, and the strategy: copy the left, copy the right or redistribute |
| `Filter` | The conditions of the `WHERE` tested after a join. Those on a single table are generally in its `Read` |
| `Group` | The expressions of the `GROUP BY` and the aggregates |
| `GroupFilter` | The conditions of the `HAVING` |
| `Result` | The name and the expression of each column. Always the last step |

- **Nothing is left out.** These steps cover all the supported SQL. The rest (`ORDER BY`, `LIMIT`, `DISTINCT`, `UNION`,
  subqueries, windows) is refused by `query`.
- **Expressions.** A text close to SQL, to read and not to run again. It shows what is computed: `BETWEEN` becomes two
  comparisons, `NULLIF` a `CASE`, and an implicit conversion a `CAST`. With several tables, a column carries the name of
  its own: `s.shop`.
- **Condition in both lists.** A source may receive only a wider form of the condition. This form is
  in `pushed`, the whole condition in `remaining`.
- **Stage number.** `stage()` is the number of the `Stage` in `rows().explain()`. It is absent, for lack of certainty, with a
  join or an aggregate without `GROUP BY`.
- **Strategy of a join.** This is the choice made before execution. A copy that turns out to be too large is replaced by
  a redistribution, and the plan does not show it.

## Limits

- The tables are joined in the order written. The only plan choice is the [copy of a small table](#joins).
- A small table that exceeds its limit makes the query fail, instead of starting it again, in two rare cases: the member
  that started it went down during a write, or a sink has already received rows when the table, read again after the loss
  of a member, has grown.
- A custom source returns all the columns of the row.
- A JDBC database sends all the rows that pass the condition: it computes no aggregate, no join and no
  `COUNT(*)`. To give it this work, use `JdbcSource.query(...)`.
- A Parquet row group is read whole as soon as one of its rows may match: the page indexes are not
  used.
- The footer of each Parquet file is read again at each query.
- A map is read partition by partition while writes continue, without a global snapshot. Joined with
  itself, it is read twice.
- The [JDBC driver](../legio-jdbc/README.md) reads the maps declared in `SqlMaps` and allowed by the
  [JDBC service](../legio-jdbc-server/README.md). HTTP, the CLI and Python give no access to SQL.

Calcite plans and Dataset executes: the [architecture](../docs/ARCHITECTURE.md#sql) describes this separation.
