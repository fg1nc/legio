<!-- Keep in sync with README.fr.md. -->

# legio-dataset-jdbc

[Français](README.fr.md)

JDBC source and destination of Legio datasets (JPMS module `io.fginc.legio.dataset.jdbc`).

Add this connector and the driver of the database to the member that submits the job and to
the [Dataset executors](../legio-dataset/README.md#place-a-stage) that access the database.
The connector announces `dataset.jdbc@1` when the Dataset service is active.
The engine checks this contract. The loading of the driver and the connection to the database
are checked when the job accesses the database.

Add [`legio-dataset-client`](../legio-dataset-client/README.md) to
submit from a member without an engine. The connector alone does not install
`legio-dataset`. Install this engine explicitly on the executors.

```java
JdbcConnector db = JdbcConnector.url("jdbc:postgresql://db/ventes", "legio", "DB_PASSWORD");
Dataset<Row> orders = Datasets.on(legio)
        .read(JdbcSource.table(db, "orders").partitionedBy("id", 0, 1_000_000, 16))
        .where(Filter.and(Filter.ge("amount", 100.0), Filter.eq("city", "Lyon")));
orders.write(JdbcSink.into(db, "big_orders"));
```

- **Connection.** The `JdbcConnector` travels with the job: each member opens its own connections. Prefer
  a password read on the member (`url(url, user, variable)` reads an environment variable).
- **Reading.** `table(db, name)` or `query(db, sql)`; `partitionedBy(column, min, max, n)` splits into
  `n` ranges (the first one also takes the `NULL` values, the outer bounds are open). SQL dates arrive as
  `java.time`, just as they are in the database: `0001-01-01` stays `0001-01-01`. An old driver that cannot
  give a `LocalDate` can shift a date before 1901 by a few days: the log of the member reports it.
- **Cancellation.** Canceling the job also stops the query running in the database, then closes the connection.
- **Columns.** `JdbcSource.table(db, "orders").columns("id", "amount")` asks the database only for these columns, plus
  those that a filter must test again. The exact name is looked for first, otherwise without regard to case.
- **Filters.** The database receives a `WHERE` with parameters and quoted names. `explain()` shows what is
  pushed down. The rows are those that `Filter` keeps, even if the database compares in another way:

    | Comparison | What the database receives |
    |---|---|
    | Integer, decimal | the same |
    | `DOUBLE` | a condition that also keeps `NaN` and both zeros |
    | Text `=` | the same, then the member excludes the texts that the collation confuses |
    | Text `<>`, `<`, `<=`, `>`, `>=` | nothing: the order depends on the collation |
    | Date | whole days, between 1583 and 9999 |
    | Boolean | the same |
    | `IS NULL`, `IS NOT NULL` | the same, except `IS NULL` on a MySQL or MariaDB date |
    | `REAL`, PostgreSQL enumerated type | nothing |
    | Time, timestamp, value of another kind than the column | the same, and the database decides alone |

    As soon as a column or a filter is requested, each partition starts with a query that returns no row
    (`SELECT * … WHERE 1 = 0`) and gives the types.

- **Writing.** One transaction per partition: a marker row `(write_id, part)` in the tracking
  table (`legio_commits` by default, created if needed), then the rows, in batches of 1,000. A second
  attempt of the same partition rolls back its transaction on a constraint violation.
  It can conclude that it succeeded only after it has found the exact marker. If the response to the
  commit is lost, the recovery with the same pair `(write_id, part)` inserts no row again.
  A new call to `write(sink)` creates another identifier and can therefore add the same rows.
- **Export run again.** `orders.write("orders-2026-03-31", JdbcSink.into(db, "big_orders"))` can be run again with the same
  id after a stop: only the partitions without a marker are inserted. The rows appear partition by partition.
  The export is complete when `write` returns. The tracking table receives one more row per export, with a negative `part`
  and a `row_count` of 0, which makes it possible to refuse the same id with another table or another number of partitions.
  To count only the partitions, filter on `part >= 0`.
  [Exact guarantee](../docs/reference/datasets.md#run-an-export-again-after-a-stop).
- **Limits.** The markers stay in the tracking table (the application must purge them, once the
  export will not be run again). A `null`
  value is bound by `setObject(i, null)`, which some drivers refuse.
