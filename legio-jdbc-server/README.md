<!-- Keep in sync with README.fr.md. -->

# Publish JDBC tables on a Legio member

[Français](README.fr.md)

With [legio-server](../legio-server/README.md#jdbc), enable the service directly with `--jdbc --jdbc-tables=orders`.

Add `io.fginc.legio:legio-jdbc-server` to the classpath of the member that receives the queries (JDK 25).
The executors must have [legio-sql](../legio-sql/README.md) and `legio-dataset`
with `service(Datasets.SERVICE)`. No JDBC port opens automatically.
The [driver guide](../legio-jdbc/README.md) presents the demo and the configuration of DBeaver.

## On the local machine

On an existing member, declare the columns of a map whose values are `Row` objects.
Map names are exact. Access requires both a declaration in `SqlMaps` and
the explicit permission of the service. A declaration alone creates no map.

```java
SqlMaps.of(node).declare("orders", SqlSchema.of(
        new SqlColumn("id", SqlType.INTEGER),
        new SqlColumn("city", SqlType.VARCHAR),
        new SqlColumn("amount", SqlType.BIGINT)));

try (var jdbc = JdbcServer.on(node).localTables("orders").start()) {
    // Keep the server open while jdbc:legio://127.0.0.1:8765 is in use
}
```

`JdbcServer` is in `io.fginc.legio.jdbc.server`. The declarations are shared between
members. Without persistence of the catalog, repeat them after a full stop of the cluster. Closing the service leaves the member active.
The member plans a single query and the Dataset engine distributes the work over the partitions.

## Remote access

Listening outside the loopback interface requires TLS and at least one named reader. Supply the TLS context
of the server and one password verifier per reader. This example assumes that the application
has an `SSLContext` named `tls` and an identity service named `accounts`.

```java
var jdbc = JdbcServer.on(node)
        .bind(new InetSocketAddress("10.0.0.12", 8765))
        .tls(tls)
        .reader("reporting", password -> accounts.verify("reporting", password), "orders")
        .maxRows(10_000)
        .start();
```

The server checks HTTP Basic at each request, including for the following pages.
The verifier must accept concurrent calls. Log neither the passwords nor the SQL values.
The detailed traces of Calcite can contain the bound values. Keep this service for a trusted
network, protect the port and apply connection and duration limits at the network level.
The anonymous local mode is incompatible with named readers.
A named reader needs a password of at least 16 characters, including when embedded. The verifier
never receives shorter passwords. Rename any reader named `operator`, `anonymous`,
`unauthenticated` or `audit` before upgrading. HTTPS requires TLS 1.3. Readers and extensions share the listener’s
[sign-in limits](../docs/reference/security.md#security).

For a directory, `.signIn(authenticator, rights)` recognizes other callers after the named readers.
`JdbcRights` answers at each request for the read, write and deletion of each map. Named readers
then become optional. `.audit(...)` receives one `JdbcOperation` per operation, before the response, refusals included.
It gives the caller, the tables and the result, and never the SQL text nor the values. The caller waits for the end of
the call and receives no response after an exception. [legio-server](../legio-server/README.md#jdbc-and-extensions)
connects these two points to its extensions.

A reader sees all the rows and columns of the allowed maps only. The server checks the declarations
again before each page. Removing a declaration with `SqlMaps.remove` makes the following reads
unavailable and keeps the data. The rows the client has already received stay readable.

## Writes by key

On [legio-server](../legio-server/README.md#managed-tables-and-writes), writes require a permission per map name.
In an embedded application, add `.writableTables("reporting", "customers")` after `.reader(...)` for
the account concerned, or `.writableTables("", "customers")` after `.localTables()` locally.
The right includes creation and reading. `.discoverMaps(true)` gives no right to write.

- `CREATE TABLE` accepts simple identifiers without quotes. The columns are normalized to lowercase.
  The single-column primary key, given on the column, is of type INTEGER, BIGINT or VARCHAR.
  Other possible types for the values: BOOLEAN, DATE, DOUBLE and DECIMAL(p,s).
  VARCHAR accepts a maximum length. `NOT NULL` is checked on writes.
- `INSERT` takes a single row and refuses duplicates with SQLState `23505`.
  `UPDATE` and `DELETE` require an equality on the immutable primary key and return 0 or 1.
  The values and the key accept `?` markers. Use `PreparedStatement` for external input.
- The conditional write applies to one key. On a conflict, `40001` reports the concurrent change.
  After `40003` or a lost connection, read the row again before you decide to retry.
  Transactions and update expressions are excluded.
- Use the same version on all members before you create tables. Java declarations stay
  separate. Managed tables cannot be replaced or removed with `SqlMaps.declare` or `remove`.

## UPSERT and JDBC batches

`UPSERT INTO customers (id, name) VALUES (42, 'Camille')` adds or replaces **the whole row**.
An omitted nullable column takes the value `NULL`, even if the row existed. To change only
the columns named, use `UPDATE`. A successful UPSERT counts as one row. An incompatible Java
entry, or a concurrent change of the row between the read and the write, causes an error.

`Statement` and `PreparedStatement` accept `addBatch()`, `executeBatch()` and `executeLargeBatch()`
for `INSERT`, `UPSERT`, `UPDATE` and `DELETE`. One call sends at most 256 operations in a
Protobuf request of 1 MiB at most. The server checks the syntax, the rights and the typed parameters
before the first write. Reads and schema changes are refused in a batch.

The operations run in order, in autocommit. Each count is 0 or 1.
The first error interrupts the batch and the successful writes stay in place. The Legio driver
returns their prefix in `BatchUpdateException.getUpdateCounts()`. When a response is lost,
no count can be confirmed. The driver then reports `40003` and replays nothing.
Check the keys before you resume. The generic Avatica driver does not decode partial counts.

## Add a column

On a managed table that you can write to, run for example

```sql
ALTER TABLE customers ADD COLUMN postal_code VARCHAR(12);
```

The command adds a single nullable column at the end of the schema, up to 256 columns.
The keywords `COLUMN` and `NULL` are optional. The clauses `NOT NULL`, `DEFAULT` and
`PRIMARY KEY` are refused. A map declared from Java or discovered stays read-only.

Only the catalog changes. The old rows stay intact in the map and SQL returns
`NULL` for the new column. The next update of each row gives it its complete form.
Refresh the JDBC metadata and prepare the statements that use this table again.
To keep inserting data of the old schema, give the column names in `INSERT`.

## Empty or drop a managed table

These commands require two permissions on the same name. In an embedded application,
add `.destructiveTables("reporting", "customers")` after
`.writableTables("reporting", "customers")`. By default, even an account with write access
can neither empty nor drop the table. A map declared from Java or discovered is always protected.

- `TRUNCATE TABLE customers` deletes the rows and keeps the columns, their constraints and the key.
- `DROP TABLE customers` deletes the rows then removes the definition from the catalog. Creating the table again under
  the same name gives it a new identity.

Both operations return 0. Prepare the statements concerned again, including after
`TRUNCATE`. The other JDBC writes on the table are excluded during the operation in a healthy cluster.
Suspend direct Java access and reserve the map for the table. A row written in Java in the same
form as a JDBC row cannot be told apart and will be deleted too. The data outside the map, for
example in an external storage loaded by read-through, is not scanned.

The server checks all the rows before the first deletion, then reads them again and removes them
conditionally, key by key. Plan for two scans of the map. The deletion over several
partitions is not atomic. A failure can leave a table partly emptied. After an
interruption or SQLState `40003`, check the remaining rows and the catalog before you retry.

## Execution limits

| Resource | Limit |
| --- | --- |
| HTTP calls being processed | 32 per service |
| Protobuf request and SQL text | 1 MiB and 65,536 characters |
| Sessions, statements and cursors | 64 sessions per reader, 64 statements per session and 16 active cursors per reader |
| Client inactivity | 15 minutes per session and 60 seconds per cursor, cleanup every 15 seconds |
| Wait for rows per call | 15 seconds, then a short or empty page and the driver asks for the rest again |
| SQL result | 100,000 rows by default, an excess is reported by an error |
| Metadata | 20,000 rows per response |
| Page and read queue | each at most 128 rows and about 1 MiB of values |

A `SELECT` with `key = ?` or `key IN (…)` on the primary key of a managed table reads only those rows. The other
conditions scan the table. Each partition stops at the number of rows requested by `Statement.setMaxRows`, or at the
limit of the service, if the query does not aggregate and none of its computations can fail.

The engine computes the partitions before it goes through the results. These limits bound the JDBC
transfer and the read queue on the member, without limiting the total memory of the distributed computation.
A row that is too large fails. An error can occur after the first pages have been delivered.
Closing the statement interrupts the scan and requests the cancellation of the computation. The tasks already started
can still finish.

A query can compute for as long as it needs, before the first row as well as between two pages.
The inactivity timeout runs only when the client no longer asks for anything. Its cursor, its computation and its
place are then freed. During the computation, the Legio driver and the standard Avatica driver ask for the
rest again without any action from the application. A proxy in front of the service must allow more than 15 seconds for a
response. To bound the duration of a read, use `Statement.setQueryTimeout` with the
[Legio driver](../legio-jdbc/README.md#long-reads).

## Verification

```sh
./gradlew :legio-jdbc:build :legio-jdbc-server:build :legio-sql:check
```

The tests start real members, query the service with both drivers and check
that readers are kept separate. The HTTPS test creates a temporary certificate and starts an isolated client JVM.
