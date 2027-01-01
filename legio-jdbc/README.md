<!-- Keep in sync with README.fr.md. -->

# Query Legio maps over JDBC

[Français](README.fr.md)

With [legio-server](../legio-server/README.md#jdbc), enable the service directly with `--jdbc --jdbc-tables=orders`.

The driver `io.fginc.legio:legio-jdbc` (Java 17 or later) queries a
[member equipped with legio-jdbc-server](../legio-jdbc-server/README.md) through Apache Avatica 1.28 and Protobuf.
The driver works on the classpath, with no Legio member, no Calcite SQL and no Dataset engine on the client side.
These modules are in development for 0.11.0.

## Build the driver

On the branch that contains this module, use a JDK 25 at the root of the repository.
Choose the command for the format you want.

| Command | Result |
| --- | --- |
| `./gradlew :legio-jdbc:driverFatJar` | A single file `legio-jdbc/build/libs/legio-jdbc-<version>-all.jar` for a SQL tool |
| `./gradlew :legio-jdbc:driver` | The driver and all its dependencies in `legio-jdbc/build/driver/` |
| `./gradlew :legio-jdbc:driverZip` | An archive `legio-jdbc/build/distributions/legio-jdbc-<version>-driver.zip` to unzip |
| `./gradlew :legio-jdbc:publishToMavenLocal` | The driver and its metadata in the local Maven repository |

In a SQL tool, load **only the `-all.jar` JAR** or **all the JARs** of the
`driver/` folder. Do not mix the two distributions. The `jar` task alone produces
the driver without its dependencies. In a Gradle application, after publishing locally, add
`mavenLocal()` and `mavenCentral()` to the repositories, then `runtimeOnly("io.fginc.legio:legio-jdbc:0.11.0-SNAPSHOT")`
to the dependencies. Use the version of your branch.

## IntelliJ IDEA with Database Tools

1. Run `./gradlew :legio-jdbc:driverFatJar`. To start the two demo members, then run `./gradlew :legio-jdbc-server:jdbcDemo`.
2. In **Data Sources and Drivers → Drivers**, create a driver named Legio.
3. In **Driver Files → + → Custom JARs**, add only `legio-jdbc/build/libs/legio-jdbc-0.11.0-SNAPSHOT-all.jar`.
4. Select the class `io.fginc.legio.jdbc.LegioDriver`. Create a source with this driver, **No auth** for the demo and the URL `jdbc:legio://127.0.0.1:8765`.
5. Click **Test Connection**, then try the SELECT below with the generic SQL dialect.

The server answers the probes `SELECT 'keep alive'` and `SELECT 1` without accessing the maps.
If an old demo returns `42000` to the probe, update the server and restart the demo.

## Try it with DBeaver

From the root of the repository with a JDK 25, start the demo.

```sh
./gradlew :legio-jdbc:driver :legio-jdbc-server:jdbcDemo
```

Two members in the same JVM use the local ports 18761 and 18762.
The second one declares and fills the maps. The first one listens on port 8765.
Wait for the message `Ready`. Any local application can read these two maps while the demo runs.

1. In **Database → Driver Manager → New**, create a generic driver named Legio.
2. In **Libraries → Add File**, select **all the JARs** of `legio-jdbc/build/driver/`.
3. Enter the class `io.fginc.legio.jdbc.LegioDriver`, the template `jdbc:legio://{host}:{port}` and port 8765.
4. Create a connection to `jdbc:legio://127.0.0.1:8765` without credentials. Open **Tables → orders → Columns**.
5. Open a SQL editor on this connection and run the query with **Ctrl+Enter**.

```sql
SELECT "city", COUNT(*) AS orders_count, SUM("amount") AS total
FROM "orders"
GROUP BY "city"
```

| city | orders_count | total |
| --- | ---: | ---: |
| Lyon | 3 | 245 |
| Nantes | 1 | 65 |
| Paris | 2 | 200 |

The order of the rows can vary. The double quotes keep the case in the DBeaver parser.
The `samples` table contains 300 rows, one of them with a NULL label.
On the demo, `UPDATE orders SET amount = 0 WHERE id = -1` must fail with SQLState `42000`.
Stop the demo with **Ctrl+C**.

## Primary key metadata

The Legio driver exposes the single-column key of managed tables with `DatabaseMetaData.getPrimaryKeys`.
The table name is literal and the search ignores case. The result keeps the names
of the catalog. The characters `%` and `_` are not wildcards here.

```java
try (var keys = connection.getMetaData().getPrimaryKeys(null, null, "customers")) {
    if (keys.next()) {
        System.out.println(keys.getString("COLUMN_NAME"));
    }
}
```

The `KEY_SEQ` column is 1. The constraint has no name, so `PK_NAME` stays NULL. Java maps,
absent tables and tables outside the rights of the reader all return an empty result.
Avatica 1.28 does not carry this call directly. Use an up-to-date Legio driver and server
to display the keys. With an old server, the list stays empty.

## From Java

Add the driver and its dependencies to the classpath. JDBC discovers the driver automatically.

```java
try (var c = DriverManager.getConnection("jdbc:legio://127.0.0.1:8765");
     var st = c.prepareStatement("SELECT id FROM orders WHERE city = ? AND amount > ?")) {
    st.setString(1, "Lyon");
    st.setLong(2, 100L);
    try (var rows = st.executeQuery()) {
        while (rows.next()) System.out.println(rows.getInt(1)); // 1
    }
}
```

For a remote connection, use `jdbc:legio:https://sql.example.org:8765` and supply
`user` and `password` separately to JDBC. The JVM must trust the certificate of the server.
The driver refuses secrets in the URL, redirects, Avatica options and HTTP outside
`127.0.0.1`, `localhost` and `[::1]`. It connects directly, without a system proxy.

To test the local service with the standard Apache Avatica driver, use
`jdbc:avatica:remote:url=http://127.0.0.1:8765/avatica;serialization=protobuf`.

## Long reads

A read has no time limit by default. You can stop it in three ways, and each one requests the cancellation of the
computation on the cluster.

| Way | Error received by the read |
| --- | --- |
| `Statement.setQueryTimeout(seconds)`, for each call to `execute`, `executeQuery` or `next` | `SQLTimeoutException`, SQLState `HYT00` |
| `Statement.cancel()` from another thread | SQLState `57014` |
| `Connection.close()` from another thread | SQLState `24000`, `07000` or `08003` depending on the moment |

After a timeout or a cancellation, open a new statement. The connection stays usable.
A write that has already started runs to its end. The standard Avatica driver ignores `setQueryTimeout`, and its
`cancel()` does not interrupt the wait for the rows.

## Managed tables

With the [write permissions](../legio-server/README.md#managed-tables-and-writes), the same driver accepts
`CREATE TABLE`, `ALTER TABLE … ADD COLUMN`, `INSERT`, `UPSERT`, `UPDATE` and `DELETE` in autocommit.
To [empty or drop a managed table](../legio-jdbc-server/README.md#empty-or-drop-a-managed-table)
with `TRUNCATE TABLE` or `DROP TABLE`, the account must also have the right to delete.
[JDBC batches](../legio-jdbc-server/README.md#upsert-and-jdbc-batches) group up to 256 writes by key.
`UPSERT` replaces the whole row. An omitted nullable column goes back to the value `NULL`.

```java
try (var p = connection.prepareStatement("UPSERT INTO customers (id, name) VALUES (?, ?)")) {
    p.setLong(1, 42L);
    p.setString(2, "Camille");
    p.addBatch();
    p.setLong(1, 43L);
    p.setString(2, "Lou");
    p.addBatch();
    int[] counts = p.executeBatch();
}
```

On an error, `BatchUpdateException.getUpdateCounts()` contains the counts already confirmed.
If the driver loses the response to a write, it reports `40003` and does not replay the request.
Check the state of the row or of the catalog before any new attempt.
Existing Java maps stay read-only.

## Scope of the read-only demo

- Apart from the two probes, a single `SELECT` statement of the [Legio SQL dialect](../legio-sql/README.md) per call.
  No write, transaction, batch or table creation. Java maps do not declare a SQL primary key.
- The `?` markers compare a column directly in `WHERE` with `=`, `<>`, `<`, `<=`, `>`, `>=`
  or `IS [NOT] DISTINCT FROM`. The driver exposes the types in `getParameterMetaData()`.
  Use the JDBC methods that match INTEGER, BIGINT, VARCHAR, BOOLEAN, DOUBLE, DECIMAL or DATE.
  The values are bound in the SQL tree and the plan is computed again at each execution.
- `Statement.setMaxRows` can shorten a result. Avatica 1.28 does not pass on this limit
  for a `PreparedStatement` that is already prepared. The cap of the server applies to both.
- Close the statement and the connection after use. If the service is lost, open a new
  connection and explicitly run the read again. A cursor does not migrate and the data may have changed.
