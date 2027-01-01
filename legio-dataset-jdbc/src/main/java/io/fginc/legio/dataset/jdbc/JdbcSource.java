package io.fginc.legio.dataset.jdbc;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A database table, or the result of a query, read as a dataset of {@link Row}s through JDBC.
 * Columns are named as the database labels them (see {@link Row#get(String)} for case); SQL dates
 * and times come as {@code java.time} values, a date as the database holds it whatever its year and the zone of the
 * member. With a driver that cannot give a {@code LocalDate}, a date before 1901 may be some days off, and the log says so.
 *
 * <pre>{@code
 * JdbcConnector db = JdbcConnector.url("jdbc:postgresql://db/shop", "reader", "SHOP_PASSWORD");
 * Dataset<Row> big = datasets.read(JdbcSource.table(db, "orders").partitionedBy("id", 0, 1_000_000, 8))
 *         .where(Filter.gt("amount", 100));        // WHERE amount > ? in each partition's query
 * }</pre>
 *
 * <p><b>Partitions.</b> One by default. {@link #partitionedBy} cuts the rows into ranges of an
 * integer column, one partition each, read in parallel: the first range also holds the rows below
 * {@code lower} and the {@code null}s, the last the rows from {@code upper} on, so no row is missed
 * whatever the bounds. Each range is one query: an index on the column helps.
 *
 * <p><b>Columns.</b> {@link #columns} keeps only some columns in the rows: the database sends no
 * other, except those a filter must be tested on again.
 *
 * <p><b>Filters.</b> A filter on plain column names, with constants JDBC binds (numbers, strings,
 * booleans, {@code java.time} dates and times), becomes part of the query's {@code WHERE}, with
 * {@code ?} parameters. The rows are those the {@link Filter} keeps, whatever the collation of the
 * database: when its rules may differ, it receives a wider condition, or none, and the filter is
 * tested again on the rows fetched. The order of texts, for one, is never its own. Only what Java
 * cannot compare with the values of the column (times and time stamps, a number with a text) is
 * left to the database, which compares as it does. Other filters run on the rows read.
 *
 * <p>Each partition reads with its own connection, opened on the member that reads it. When the job is cancelled, so is
 * the statement the database is running for it.
 *
 * @param connector opens the connections
 * @param relation  a table name, or a query
 * @param query     whether {@code relation} is a query
 * @param column    the integer column of the ranges, {@code null} for a single partition
 * @param fetchSize rows fetched per round trip; a read runs in a transaction of its own, rolled back
 *                  at the end, so that drivers such as PostgreSQL stream the rows instead of sending
 *                  them all at once
 * @param columns   the columns of the rows, in this order, or {@code null} for all
 */
public record JdbcSource(
        JdbcConnector connector,
        String relation,
        boolean query,
        String column,
        long lower,
        long upper,
        int partitions,
        int fetchSize,
        List<String> columns)
        implements DataSource<Row, JdbcSource.Range> {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcSource.class);

    /** How long a database has to stop a statement before its connection is dropped. */
    private static final Duration CANCEL = Duration.ofSeconds(5);

    /// Configures a JDBC read from a table or query, validating table names for table reads.
    ///
    /// @param connector opens the connections
    /// @param relation a table name, or a query
    /// @param query whether `relation` is a query
    /// @param column the integer column of the ranges, `null` for a single partition
    /// @param lower lower bound used to calculate the read ranges
    /// @param upper upper bound used to calculate the read ranges
    /// @param partitions number of ranges used for parallel reads
    /// @param fetchSize rows fetched per round trip
    /// @param columns the columns of the rows, in this order, or `null` for all
    public JdbcSource {
        Objects.requireNonNull(connector, "connector");
        Objects.requireNonNull(relation, "relation");
        if (!query) {
            Sql.name(relation);
        }
        if (column != null) {
            Sql.name(column);
            if (partitions < 1 || upper <= lower) {
                throw new IllegalArgumentException("Ranges need lower < upper and at least one partition: " + lower
                        + ", " + upper + ", " + partitions);
            }
        }
        if (fetchSize < 1) {
            throw new IllegalArgumentException("fetchSize " + fetchSize);
        }
        columns = columns == null ? null : List.copyOf(columns);
    }

    /// Configures a read of every column.
    ///
    /// @param connector opens the connections
    /// @param relation a table name, or a query
    /// @param query whether `relation` is a query
    /// @param column the integer column of the ranges, `null` for a single partition
    /// @param lower lower bound used to calculate the read ranges
    /// @param upper upper bound used to calculate the read ranges
    /// @param partitions number of ranges used for parallel reads
    /// @param fetchSize rows fetched per round trip
    public JdbcSource(
            JdbcConnector connector,
            String relation,
            boolean query,
            String column,
            long lower,
            long upper,
            int partitions,
            int fetchSize) {
        this(connector, relation, query, column, lower, upper, partitions, fetchSize, null);
    }

    /// The rows of table `table` (a plain, optionally qualified name), in one partition.
    ///
    /// @param table database table name
    /// @param connector factory opening database connections on executing members
    /// @return a dataset source reading that table
    public static JdbcSource table(JdbcConnector connector, String table) {
        return new JdbcSource(connector, table, false, null, 0, 0, 1, 1000);
    }

    /// The rows of `sql`, a `SELECT`, in one partition. Filters wrap it in a subquery.
    ///
    /// @param connector factory opening database connections on executing members
    /// @param sql SQL query supplying the rows to read
    /// @return a dataset source evaluating the query
    public static JdbcSource query(JdbcConnector connector, String sql) {
        return new JdbcSource(connector, sql, true, null, 0, 0, 1, 1000);
    }

    /// The same rows in `partitions` ranges of integer column `column`, of equal width from `lower` to
    /// `upper`.
    ///
    /// @param column integer column used to divide the input into ranges
    /// @param lower lower bound used to calculate the read ranges
    /// @param upper upper bound used to calculate the read ranges
    /// @param partitions number of ranges used for parallel reads
    /// @return a source issuing separate reads for the computed ranges
    public JdbcSource partitionedBy(String column, long lower, long upper, int partitions) {
        return new JdbcSource(connector, relation, query, column, lower, upper, partitions, fetchSize, columns);
    }

    /// The same source, fetching `rows` rows per round trip.
    ///
    /// @param rows number of rows requested from the driver per fetch
    /// @return a source with the specified fetch hint
    public JdbcSource fetchSize(int rows) {
        return new JdbcSource(connector, relation, query, column, lower, upper, partitions, rows, columns);
    }

    /// The same source, whose rows hold only `columns`, in this order, each found by its exact name, else
    /// ignoring case. A name the table does not have fails the read.
    ///
    /// @param columns names of the columns to read, whatever characters they have
    /// @return a source reading the selected columns
    public JdbcSource columns(String... columns) {
        return new JdbcSource(
                connector, relation, query, column, lower, upper, partitions, fetchSize, List.of(columns));
    }

    /**
     * One partition: the rows whose column is in {@code [from, to)}; a {@code null} bound is open,
     * and the first range also holds the {@code null}s.
     */
    public record Range(int index, Long from, Long to) implements DataSource.Split {}

    @Override
    public Set<Capability> requirements() {
        return Set.of(JdbcCapability.CAPABILITY);
    }

    @Override
    public Set<Capability> localRequirements() {
        return requirements();
    }

    @Override
    public List<Range> splits() {
        if (column == null) {
            return List.of(new Range(0, null, null));
        }
        // A BIGINT interval can span 2^64 - 1. Compute each cut exactly once, before issuing
        // any queries: wrapping or rounding the width can give adjacent queries overlapping rows.
        BigInteger start = BigInteger.valueOf(lower);
        BigInteger width = BigInteger.valueOf(upper).subtract(start);
        BigInteger count = BigInteger.valueOf(partitions);
        List<Range> ranges = new ArrayList<>(partitions);
        Long from = null;
        for (int i = 1; i < partitions; i++) {
            long to = start.add(width.multiply(BigInteger.valueOf(i)).divide(count))
                    .longValueExact();
            ranges.add(new Range(i - 1, from, to));
            from = to;
        }
        ranges.add(new Range(partitions - 1, from, null));
        return ranges;
    }

    @Override
    public Iterator<Row> read(Range range, Filter filter, TaskContext task) throws SQLException {
        if (Thread.currentThread().isInterrupted()) throw new SQLException("The read was cancelled");
        var read = new Read();
        // Keep the task's interrupt away from drivers that consume it while opening the connection.
        // An embedded database can compute without blocking, so do not occupy a virtual thread carrier.
        Thread worker = Thread.ofPlatform().daemon().name("legio-jdbc-query").start(() -> {
            try {
                read.result.complete(open(range, filter, task, read));
            } catch (Throwable e) {
                read.result.completeExceptionally(e);
            }
        });
        try {
            return read.result.get();
        } catch (ExecutionException e) {
            throw failure(e.getCause());
        } catch (InterruptedException e) {
            try {
                read.stop(worker);
            } finally {
                Thread.currentThread().interrupt();
            }
            throw new SQLException("The read was cancelled");
        }
    }

    private Rows open(Range range, Filter filter, TaskContext task, Read read) throws SQLException {
        Connection connection = connector.connect();
        if (read.cancelled) {
            connection.close();
            throw new SQLException("The read was cancelled");
        }
        boolean autoCommit = true;
        try {
            // PostgreSQL, among others, honours the fetch size only within a transaction: in auto-commit
            // it sends the whole result at once, and the range lands in the member's heap.
            autoCommit = connection.getAutoCommit();
            if (autoCommit) {
                connection.setAutoCommit(false);
            }
            Query statement = query(connection, range, filter);
            LOG.debug("Partition {} on {}", range.index(), task.member());
            PreparedStatement prepared = connection.prepareStatement(statement.sql());
            prepared.setFetchSize(fetchSize);
            for (int i = 0; i < statement.parameters().size(); i++) {
                prepared.setObject(i + 1, statement.parameters().get(i));
            }
            read.statement = prepared;
            if (read.cancelled) throw new SQLException("The read was cancelled");
            return new Rows(connection, prepared.executeQuery(), autoCommit, statement);
        } catch (SQLException | RuntimeException | Error e) {
            try (connection) {
                Rows.release(connection, autoCommit);
            } catch (SQLException | RuntimeException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    private static final class Read {
        final CompletableFuture<Rows> result = new CompletableFuture<>();
        volatile boolean cancelled;
        volatile PreparedStatement statement;

        void stop(Thread worker) throws SQLException {
            cancelled = true;
            // Completion can race the interrupt. The caller will never take ownership of these rows.
            result.thenAccept(rows -> {
                try {
                    rows.close();
                } catch (SQLException e) {
                    LOG.debug("Cannot close a cancelled read", e);
                }
            });
            PreparedStatement prepared = statement;
            if (prepared == null) return; // still opening: the worker will see cancelled before executing
            long deadline = System.nanoTime() + CANCEL.toNanos();
            try {
                // A cancellation sent before executeQuery starts can be lost.
                while (!result.isDone() && System.nanoTime() < deadline) {
                    prepared.cancel();
                    if (worker.join(Duration.ofMillis(100))) return;
                }
            } catch (SQLException | InterruptedException e) {
                LOG.debug("Statement not cancelled");
            }
            if (!result.isDone()) prepared.getConnection().abort(Runnable::run);
        }
    }

    private static SQLException failure(Throwable cause) {
        return switch (cause) {
            case SQLException e -> e;
            case RuntimeException e -> throw e;
            case Error e -> throw e;
            default -> new SQLException(cause);
        };
    }

    private String from() {
        return query ? "(" + relation + ") legio_query" : relation;
    }

    /** What to ask {@code connection} for; it first describes the columns when a name or a type matters. */
    private Query query(Connection connection, Range range, Filter filter) throws SQLException {
        Relation described = columns == null && filter == null ? null : Relation.of(connection, from());
        String name = column;
        if (name != null && described != null && described.index(name) >= 0) {
            String reference = described.reference(described.index(name));
            name = reference == null ? name : reference;
        }
        List<String> conditions = new ArrayList<>();
        List<Object> bounds = new ArrayList<>();
        if (range.from() != null) {
            conditions.add(name + " >= ?");
            bounds.add(range.from());
        }
        if (range.to() != null) {
            conditions.add(range.index() == 0 ? "(" + name + " < ? OR " + name + " IS NULL)" : name + " < ?");
            bounds.add(range.to());
        }
        return described == null
                ? Query.all(from(), conditions, bounds)
                : Query.of(described, columns, filter, conditions, bounds);
    }

    @Override
    public boolean accepts(Filter filter) {
        return Sql.supports(filter);
    }

    @Override
    public String describe() {
        String what = query ? "jdbc query" : "jdbc table '" + relation + "'";
        String cut = column == null ? "" : " by " + column + " (" + partitions + " ranges)";
        return what + cut + (columns == null ? "" : columns.isEmpty() ? ", no column" : ", columns " + columns);
    }

    /**
     * The rows of a result set; closes it and its connection at the end, after ending the read's
     * transaction and giving the connection back its auto-commit.
     */
    private static final class Rows implements Iterator<Row>, AutoCloseable {
        /**
         * From here on, {@code java.sql} and {@code java.time} agree on the day and the offset of an instant. Before,
         * {@code java.sql} uses the Julian calendar until 1582, and not the local mean time of a zone.
         */
        private static final long EXACT = Instant.parse("1901-01-01T00:00:00Z").toEpochMilli();

        private final Connection connection;
        private final ResultSet rows;
        private final boolean autoCommit;
        private final Query query;
        private final List<String> fetched;
        private final List<String> names;
        /** Whether a row fetched is already a row of the source. */
        private final boolean whole;
        /** The columns whose dates the driver does not give as {@code java.time}. */
        private final BitSet refused = new BitSet();

        private final BitSet warned = new BitSet();

        private Row next;
        private boolean closed;

        Rows(Connection connection, ResultSet rows, boolean autoCommit, Query query) throws SQLException {
            this.connection = connection;
            this.rows = rows;
            this.autoCommit = autoCommit;
            this.query = query;
            this.fetched = query.fetched() == null ? Relation.names(rows.getMetaData()) : query.fetched();
            this.names = query.fetched() == null
                    ? fetched
                    : query.kept().stream().map(fetched::get).toList();
            this.whole = names.equals(fetched);
        }

        @Override
        public boolean hasNext() {
            try {
                while (next == null && !closed) {
                    if (!rows.next()) {
                        close();
                        return false;
                    }
                    Object[] values = new Object[fetched.size()];
                    for (int i = 0; i < values.length; i++) {
                        values[i] = value(i);
                    }
                    Row row = new Row(fetched, Arrays.asList(values));
                    if (query.check() == null || query.check().test(row)) {
                        next = whole ? row : kept(values);
                    }
                }
                return next != null;
            } catch (SQLException e) {
                throw new IllegalStateException("Cannot read a row: " + e.getMessage(), e);
            }
        }

        private Row kept(Object[] values) {
            Object[] kept = new Object[names.size()];
            for (int i = 0; i < kept.length; i++) {
                kept[i] = values[query.kept().get(i)];
            }
            return new Row(names, Arrays.asList(kept));
        }

        @Override
        public Row next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            Row row = next;
            next = null;
            return row;
        }

        /** A value of the current row: {@code java.sql} dates and times as {@code java.time}, anything else as it is. */
        private Object value(int index) throws SQLException {
            return switch (rows.getObject(index + 1)) {
                case java.sql.Date d -> local(index, LocalDate.class, d.toLocalDate(), d.getTime() < EXACT);
                // A recent time stamp stays as the driver places it in the zone of the member: asked for a local
                // one, some drivers would give it in the zone of the database.
                case java.sql.Timestamp t ->
                    t.getTime() < EXACT
                            ? local(index, LocalDateTime.class, t.toLocalDateTime(), true)
                            : t.toLocalDateTime();
                case java.sql.Time t -> t.toLocalTime();
                case null -> null;
                case Object other -> other;
            };
        }

        /**
         * The same value asked from the driver as a {@code type}, which has no zone and only one calendar, or {@code
         * converted} when the driver refuses. It is then asked no more for this column.
         *
         * @param converted the value as {@code java.sql} converts it
         * @param old       whether {@code converted} may not be the value in the database
         */
        private <T> T local(int index, Class<T> type, T converted, boolean old) {
            if (!refused.get(index)) {
                try {
                    T value = type.cast(rows.getObject(index + 1, type));
                    if (value != null) {
                        return value;
                    }
                } catch (SQLException | RuntimeException | LinkageError e) {
                    LOG.debug("The driver gives no {} for column {}", type.getSimpleName(), fetched.get(index), e);
                }
                refused.set(index);
            }
            if (old && !warned.get(index)) {
                warned.set(index);
                LOG.warn(
                        "The driver gives no {} for column {}: its values before 1901 may be some days off",
                        type.getSimpleName(),
                        fetched.get(index));
            }
            return converted;
        }

        @Override
        public void close() throws SQLException {
            if (closed) {
                return;
            }
            closed = true;
            try (connection) {
                try {
                    rows.getStatement().close();
                } finally {
                    release(connection, autoCommit);
                }
            }
        }

        /** Ends the read's transaction, which wrote nothing, and restores auto-commit if it was on. */
        static void release(Connection connection, boolean autoCommit) throws SQLException {
            if (connection.getAutoCommit()) {
                return;
            }
            connection.rollback();
            if (autoCommit) {
                connection.setAutoCommit(true);
            }
        }
    }
}
